from __future__ import annotations

from contextlib import ExitStack
from logging import Logger
from math import inf
from typing import Any

from flockwave.concurrency import CancellableTaskGroup
from trio import Nursery, TooSlowError, fail_after, open_nursery, sleep_forever
from trio_util import periodic

from flockwave.server.ext.base import Extension
from flockwave.server.model.clock import Clock
from flockwave.server.model.log import Severity
from flockwave.server.model.messages import FlockwaveMessage, FlockwaveResponse
from flockwave.server.tasks import wait_for_dict_items, wait_until

from .clock import ClockSynchronizationHandler, ShowClock, ShowEndClock
from .config import (
    AuthorizationScope,
    DroneShowConfiguration,
    LightConfiguration,
    StartMethod,
)
from .logging import ShowUploadLoggingMiddleware
from .rth import RTHPlanRegistry, RTHRequestRefused, plan_rth_dispatch

__all__ = ("authorizes_flight", "construct", "dependencies", "description")


def authorizes_flight(config: DroneShowConfiguration) -> bool:
    """Whether a configuration lets the drones fly the show (live or
    rehearsal; lights-only authorizations do not take off)."""
    return config.authorized_to_start and config.authorization_scope in (
        AuthorizationScope.LIVE,
        AuthorizationScope.REHEARSAL,
    )


DEFAULT_RTH_COMMAND_LATENCY_MS = 1000
"""Default margin between the current show time and the earliest branch time
that an RTH command may name, in milliseconds."""


class DroneShowExtension(Extension):
    """Extension that prepares the server to be able to manage drone shows.

    The extension provides three signals via the `signals` extension; `show:start`
    is emitted when the show starts, `show:config_updated` is emitted when
    the configuration of the show startup changes, and `show:lights_updated` is
    emitted when the configuration of the LED lights on the drones changes. The
    latter two receive a keyword argument named `config` that contains the new
    configuration.
    """

    log: Logger

    _clock: ShowClock | None
    _clock_sync: ClockSynchronizationHandler
    _end_clock: ShowEndClock | None
    _end_clock_sync: ClockSynchronizationHandler

    _log_middleware: ShowUploadLoggingMiddleware | None

    _rth_plans: RTHPlanRegistry
    _rth_command_latency_us: int

    _nursery: Nursery | None
    _show_tasks: CancellableTaskGroup | None

    def __init__(self):
        super().__init__()

        self._clock = None
        self._clock_sync = ClockSynchronizationHandler()

        self._end_clock = None
        self._end_clock_sync = ClockSynchronizationHandler()

        self._log_middleware = None

        self._nursery = None
        self._show_tasks = None

        self._config = DroneShowConfiguration()
        self._last_not_ready_warning: tuple[object, str] | None = None
        self._lights = LightConfiguration()

        self._rth_plans = RTHPlanRegistry()
        self._rth_command_latency_us = DEFAULT_RTH_COMMAND_LATENCY_MS * 1000

    def exports(self) -> dict[str, Any]:
        return {
            "clear_rth_plan": self._rth_plans.clear,
            "get_clock": self._get_clock,
            "get_configuration": self._get_configuration,
            "get_last_uploaded_show_metadata": self._get_last_uploaded_show_metadata,
            "get_light_configuration": self._get_light_configuration,
            "get_point_of_no_return_seconds": self._get_point_of_no_return_seconds,
            "is_start_locked": self._is_start_locked,
            "schedule_start": self._schedule_start,
            "warn_start_not_ready": self._warn_start_not_ready,
        }

    def handle_SHOW_CFG(self, message, sender, hub):
        return hub.create_response_or_notification(
            body={"configuration": self._config.json}, in_response_to=message
        )

    def handle_SHOW_LIGHTS(self, message, sender, hub):
        return hub.create_response_or_notification(
            body={"configuration": self._lights.json}, in_response_to=message
        )

    def handle_SHOW_SETCFG(self, message, sender, hub):
        try:
            config = message.body.get("configuration", {})

            # If the "config" object contains a key named "start", and it has
            # no sub-key named "clock", it means that we are working with an
            # older version of Axio Control that did not have support for
            # MIDI timecode. In this case, we assume that the clock is explicitly
            # set to None.
            #
            # Similarly, if the "start" object contains a key named "authorized"
            # but no key named "authorizationScope", it means that we are working
            # with an older version of Axio Control that did not have support for
            # authorization scopes. In this case, we assume that the authorization
            # scope is set to "live" if the show is authorized to start and
            # "none" otherwise.
            if (
                isinstance(config, dict)
                and "start" in config
                and isinstance(config["start"], dict)
            ):
                start_settings = config["start"]
                if "clock" not in start_settings:
                    config["start"]["clock"] = None
                if (
                    "authorized" in start_settings
                    and "authorizationScope" not in start_settings
                ):
                    authorized = bool(start_settings["authorized"])
                    config["start"]["authorizationScope"] = (
                        "live" if authorized else "none"
                    )

            candidate = self._candidate(config)
            self._ensure_start_not_moved(candidate)
            self._ensure_anchors_allow_start(candidate)
            self._config.update_from_json(config)
            return hub.acknowledge(message)
        except Exception as ex:
            return hub.acknowledge(message, outcome=False, reason=str(ex))

    async def handle_SHOW_RTH(
        self, message: FlockwaveMessage, sender, hub
    ) -> FlockwaveResponse:
        """Sends the requested drones home along their certified RTH paths
        (AxioStack ``contracts/gdm-ground-rth.md``).
        """
        assert self.app is not None

        body = message.body
        if body.get("all") is True and "ids" not in body:
            # "All" means the drones of the show, as Control assigned them;
            # without an assignment, every drone that holds a plan.
            target_ids = [
                uav_id for uav_id in self._config.uav_ids if uav_id is not None
            ] or self._rth_plans.uav_ids
        elif (
            "all" not in body
            and isinstance(body.get("ids"), list)
            and all(isinstance(uav_id, str) and uav_id for uav_id in body["ids"])
        ):
            target_ids = body["ids"]
        else:
            return hub.acknowledge(
                message,
                outcome=False,
                reason="Request either 'ids' or 'all': true",
            )

        try:
            dispatch = plan_rth_dispatch(
                self._rth_plans,
                target_ids,
                show_time_us=self._get_show_time_us(),
                latency_us=self._rth_command_latency_us,
            )
        except RTHRequestRefused as ex:
            self.log.warning(f"RTH refused: {ex}")
            return hub.acknowledge(message, outcome=False, reason=str(ex))

        self.log.warning(
            f"RTH at show time {dispatch.branch_time_us / 1e6:.3f} s for "
            f"{len(dispatch.uav_ids)} drone(s): {', '.join(dispatch.uav_ids)}"
        )

        response = hub.create_response_or_notification(
            body={"branchTimeUs": dispatch.branch_time_us}, in_response_to=message
        )
        for uav_id, reason in dispatch.errors.items():
            response.add_error(uav_id, reason)

        await self.app.dispatch_driver_method(
            self.app.sort_uavs_by_drivers(dispatch.uav_ids, response),
            "send_show_rth_signal",
            {"branch_time_us": dispatch.branch_time_us},
            response,
            sender,
        )
        return response

    def handle_SHOW_SETLIGHTS(self, message, sender, hub):
        try:
            self._lights.update_from_json(message.body.get("configuration", {}))
            return hub.acknowledge(message)
        except Exception as ex:
            return hub.acknowledge(message, outcome=False, reason=str(ex))

    async def run(self, app, configuration, logger):
        self._clock = ShowClock()
        self._end_clock = ShowEndClock()

        self._clock_sync.log = logger
        self._clock_sync.notify = lambda message: app.request_to_send_SYS_MSG_message(
            message, severity=Severity.WARNING
        )
        self._clock_sync.notify_late_start = self._notify_late_start
        self._end_clock_sync.log = logger

        handlers = {
            "SHOW-CFG": self.handle_SHOW_CFG,
            "SHOW-LIGHTS": self.handle_SHOW_LIGHTS,
            "SHOW-SETCFG": self.handle_SHOW_SETCFG,
            "SHOW-SETLIGHTS": self.handle_SHOW_SETLIGHTS,
            "X-SHOW-RTH": self.handle_SHOW_RTH,
        }

        self._config.start_method = StartMethod(
            configuration.get("default_start_method", "rc")
        )

        try:
            point_of_no_return_seconds = int(
                configuration.get("point_of_no_return_seconds", -12)
            )
        except ValueError:
            self.log.warning(
                "Invalid value for 'point_of_no_return_seconds' in configuration, "
                "using default value of -12 seconds"
            )
            point_of_no_return_seconds = -12

        if point_of_no_return_seconds > -12:
            # The drones freeze their start 10 s before it; the schedule they
            # freeze must stop changing early enough to reach all of them
            self.log.warning(
                "'point_of_no_return_seconds' must be -12 or earlier, using -12"
            )
            point_of_no_return_seconds = -12

        self._clock_sync.point_of_no_return_seconds = point_of_no_return_seconds

        try:
            rth_command_latency_ms = int(
                configuration.get(
                    "rth_command_latency_ms", DEFAULT_RTH_COMMAND_LATENCY_MS
                )
            )
        except ValueError:
            self.log.warning(
                "Invalid value for 'rth_command_latency_ms' in configuration, "
                f"using default value of {DEFAULT_RTH_COMMAND_LATENCY_MS} ms"
            )
            rth_command_latency_ms = DEFAULT_RTH_COMMAND_LATENCY_MS

        self._rth_command_latency_us = max(rth_command_latency_ms, 0) * 1000

        self.log.info(
            "Default show start method: %s", self._config.start_method.describe()
        )
        self.log.info(
            "Show clock stops following the timecode from T = %d seconds to the end of the show",
            point_of_no_return_seconds,
        )

        async with open_nursery() as self._nursery:
            assert self._nursery is not None

            self._log_middleware = ShowUploadLoggingMiddleware(self.log)
            self._show_tasks = CancellableTaskGroup(self._nursery)

            with ExitStack() as stack:
                stack.enter_context(
                    self._config.updated.connected_to(
                        self._on_config_updated,
                        sender=self._config,
                    )
                )
                stack.enter_context(
                    self._lights.updated.connected_to(
                        self._on_lights_updated,
                        sender=self._lights,
                    )
                )
                stack.enter_context(
                    self._clock.started.connected_to(
                        self._on_show_clock_changed,
                        sender=self._clock,
                    )
                )
                stack.enter_context(
                    self._clock.stopped.connected_to(
                        self._on_show_clock_changed,
                        sender=self._clock,
                    )
                )
                stack.enter_context(
                    self._clock.changed.connected_to(
                        self._on_show_clock_changed,
                        sender=self._clock,
                    )
                )
                stack.enter_context(app.import_api("clocks").use_clock(self._clock))
                stack.enter_context(app.import_api("clocks").use_clock(self._end_clock))
                stack.enter_context(app.message_hub.use_message_handlers(handlers))
                stack.enter_context(
                    app.message_hub.use_request_middleware(self._log_middleware)
                )
                stack.enter_context(self._clock_sync.use_secondary_clock(self._clock))
                stack.enter_context(
                    self._end_clock_sync.use_secondary_clock(self._end_clock)
                )
                await sleep_forever()

    def _notify_late_start(self, message: str) -> None:
        """Warns the operator about a start that reaches the drones too late,
        if the server is going to start the show by itself."""
        if (
            self.app is not None
            and self._config.start_method is StartMethod.AUTO
            and self._config.authorized_to_start
        ):
            self.app.request_to_send_SYS_MSG_message(message, severity=Severity.WARNING)

    def _warn_start_not_ready(self, reason: str) -> None:
        """Warns the operator that not every drone of the show is ready for the
        scheduled start. The start time and the authorization stay as they are:
        cancelling is the operator's decision (a drone may be left out on
        purpose, and a short network starvation is not a reason to abort).
        The same reason is reported once per scheduled start.

        Args:
            reason: which drones are not ready and why, for the operator
        """
        key = (self._config.start_time_on_clock, reason)
        if key == getattr(self, "_last_not_ready_warning", None):
            return
        self._last_not_ready_warning = key
        message = f"Not every drone of the show is ready: {reason}"
        self.log.warning(message)
        if self.app is not None:
            self.app.request_to_send_SYS_MSG_message(message, severity=Severity.WARNING)

    def _get_clock(self) -> ShowClock | None:
        """Returns a reference to the show clock."""
        return self._clock

    def _get_show_time_us(self) -> int | None:
        """Returns the current show time in microseconds, or ``None`` if the
        show clock is not running.
        """
        if self._clock is None or not self._clock.running:
            return None
        return int(self._clock.seconds * 1_000_000)

    def _schedule_start(self, start_time: float) -> None:
        """Schedules the show start at the given UNIX timestamp through the
        regular configuration-update path, exactly as if a client had set it
        (all change signals fire, so the start time propagates to the drones
        and to connected clients). Switches the start method to AUTO: the
        caller (e.g. the RC start reflector) has turned an external trigger
        into a concrete scheduled start owned by the server."""
        config = {
            "start": {
                "time": start_time,
                "clock": None,
                "method": "auto",
                "authorized": self._config.authorized_to_start,
                "authorizationScope": self._config.authorization_scope.value,
            }
        }
        candidate = self._candidate(config)
        self._ensure_start_not_moved(candidate)
        self._ensure_anchors_allow_start(candidate)
        self._config.update_from_json(config)

    def _candidate(self, config: Any) -> DroneShowConfiguration | None:
        """The configuration a SHOW-SETCFG update would produce, for the
        start guards to judge; None for an update that is not a dict."""
        if not isinstance(config, dict):
            return None
        updated = self._config.clone()
        updated.update_from_json(config)
        return updated

    def _ensure_start_not_moved(self, updated: DroneShowConfiguration | None) -> None:
        """Raises an error if the updated configuration moves a locked
        start. Clearing a locked start (aborting the show) is allowed.
        """
        if updated is None or not self._is_start_locked():
            return
        if updated.start_time_on_clock is not None and (
            updated.clock != self._config.clock
            or updated.start_time_on_clock != self._config.start_time_on_clock
            or updated.start_method != self._config.start_method
        ):
            point_of_no_return = self._clock_sync.point_of_no_return_seconds
            raise RuntimeError(
                f"The start is locked from T{point_of_no_return:.0f} s; only "
                "abort (clear the start) is possible"
            )

    def _ensure_anchors_allow_start(
        self, updated: DroneShowConfiguration | None
    ) -> None:
        """Raises an error if the updated configuration authorizes a flight
        (live or rehearsal), or gives an authorized one a new start or more
        drones, while the rtls extension refuses it (the anchors are not
        locked). An abort is never refused: revoking, and clearing an
        existing start whatever else the update changes; nor is a
        lights-only authorization or removing drones."""
        if updated is None or not authorizes_flight(updated):
            return
        current = self._config
        if authorizes_flight(current):
            if (
                updated.start_time_on_clock is None
                and current.start_time_on_clock is not None
            ):
                return
            added = {i for i in updated.uav_ids if i} - set(current.uav_ids)
            if not added and (
                updated.start_time_on_clock,
                updated.clock,
                updated.start_method,
            ) == (
                current.start_time_on_clock,
                current.clock,
                current.start_method,
            ):
                return
        refusal = self._anchor_start_refusal()
        if refusal is not None:
            raise RuntimeError(f"Show start refused: {refusal}")

    def _anchor_start_refusal(self) -> str | None:
        """The rtls extension's reason to refuse a show start, None when it
        has none or is not loaded (no RTLS cell, no requirement)."""
        if self.app is None:
            return None
        try:
            rtls = self.app.import_api("rtls")
            if not rtls.loaded:
                return None
            return rtls.show_start_refusal()
        except (AttributeError, KeyError, RuntimeError):
            return None

    def _is_start_locked(self) -> bool:
        """Returns whether the show start is final: from the point of no
        return to the end of the show. The drones commit to their start ten
        seconds before it; only an abort (clearing the start) remains.
        """
        clock = self._clock
        point_of_no_return = self._clock_sync.point_of_no_return_seconds
        if clock is None or not clock.running or point_of_no_return is None:
            return False
        seconds = clock.seconds
        duration = self._config.duration
        return seconds >= point_of_no_return and (
            duration is None or seconds < duration
        )

    def _get_configuration(self) -> DroneShowConfiguration:
        """Returns a copy of the current drone show configuration."""
        return self._config.clone()

    def _get_last_uploaded_show_metadata(self):
        """Returns the metadata of the last uploaded show."""
        return self._log_middleware.last_show_metadata if self._log_middleware else None

    def _get_point_of_no_return_seconds(self) -> float | None:
        """Returns the show clock time after which a started show no longer
        follows changes of the clock it is synchronized to.
        """
        return self._clock_sync.point_of_no_return_seconds

    def _get_light_configuration(self) -> LightConfiguration:
        """Returns a copy of the current LED lgiht configuration."""
        return self._lights.clone()

    def _on_config_updated(self, sender) -> None:
        """Handler that is called when the configuration of the start settings
        of the show was updated from any source.
        """
        assert self.app is not None

        self._sync_show_clocks_to(
            self._config.clock, self._config.start_time_on_clock, self._config.duration
        )

        if self._show_tasks is not None:
            self._show_tasks.cancel_all()

            if self._should_run_countdown:
                self._show_tasks.start_soon(self._start_show_when_needed)
                self._show_tasks.start_soon(self._manage_countdown_before_start)

        self.log.info(self._config.format())

        assert self.app is not None
        updated_signal = self.app.import_api("signals").get("show:config_updated")
        updated_signal.send(self, config=self._config.clone())

        # Clients read the settings again: a start the server cancelled, or
        # one that another client set, would not reach them otherwise
        hub = self.app.message_hub
        hub.enqueue_broadcast_message(
            hub.create_notification(
                {"type": "X-SHOW-CFG", "configuration": self._config.json}
            )
        )

    def _on_lights_updated(self, sender) -> None:
        """Handler that is called when the configuration of the LED lights was
        updated from any source.
        """
        assert self.app is not None
        updated_signal = self.app.import_api("signals").get("show:lights_updated")
        updated_signal.send(self, config=self._lights.clone())

    def _on_show_clock_changed(self, sender, *, delta: float | None = None) -> None:
        """Handler that is called when the show clock is started, stopped or
        adjusted.
        """
        assert self.app is not None
        changed_signal = self.app.import_api("signals").get("show:clock_changed")
        changed_signal.send(self)

    @property
    def _should_run_countdown(self) -> bool:
        """Returns whether the extension should run the clock countdown, given
        its current configuration.
        """
        return (
            self._config.authorized_to_start
            and self._clock is not None
            and self._clock.start_time is not None
            and self._config.start_method is StartMethod.AUTO
        )

    def _sync_show_clocks_to(
        self, clock_id: str | None, time: float | None, duration: float | None
    ) -> None:
        """Configures the clock synchronization handler such that it syncs the
        show clock to the clock with the given ID, assuming that the show clock
        must reach zero when the clock with the given ID reaches the given
        time, in seconds.

        When the clock ID is ``None``, assumes that the given time is an absolute
        start time expressed as the number of seconds since the UNIX epoch.

        Args:
            clock_id: ID of the clock to synchronize the show clock to, or
                ``None`` if we must synchronize to absolute time
            time: timestamp to synchronize the start to
            duration: expected duration of the show, in seconds
        """
        primary_clock: Clock | None

        end_time = time if time is not None else None
        if end_time is not None and duration is not None:
            end_time += duration

        self._clock_sync.end_of_show_seconds = duration or None

        if self.app is None:
            self._clock_sync.disable_and_stop()
            self._end_clock_sync.disable_and_stop()

        elif clock_id is None:
            self._clock_sync.disable()
            self._end_clock_sync.disable()
            if self._clock is not None:
                self._clock.reference_time = time
            if self._end_clock is not None:
                self._end_clock.reference_time = end_time

        else:
            registry = self.app.import_api("clocks").registry
            try:
                primary_clock = registry.find_by_id(clock_id)
            except KeyError:
                primary_clock = None

            if primary_clock and time is not None:
                self._clock_sync.synchronize_to(primary_clock, time)
                if end_time is not None:
                    self._end_clock_sync.synchronize_to(primary_clock, end_time)
                else:
                    self._end_clock_sync.disable_and_stop()
            elif time is not None and self._clock_sync.is_freewheeling_on(
                clock_id, time
            ):
                self.log.warning(
                    f"Clock {clock_id!r} is gone; the show clock keeps "
                    f"freewheeling on the server clock"
                )
            else:
                self._clock_sync.disable_and_stop()
                self._end_clock_sync.disable_and_stop()

    async def _start_show_when_needed(self) -> None:
        assert self.app is not None
        start_signal = self.app.import_api("signals").get("show:start")

        assert self._clock is not None
        await wait_until(self._clock, seconds=0, edge_triggered=True)

        self._start_uavs_if_needed()
        start_signal.send(self)

        delay = int(self._clock.seconds * 1000)
        if delay >= 1:
            self.log.warning(f"Started show with a delay of {delay} ms")
        else:
            self.log.info("Started show accurately")

    async def _manage_countdown_before_start(self) -> None:
        assert self._clock is not None
        await wait_until(self._clock, seconds=-11, edge_triggered=False)

        last_seconds = -inf
        try:
            async for _ in periodic(1):
                seconds = self._clock.seconds
                if not self._should_run_countdown:
                    break
                elif last_seconds > seconds:
                    self._notify_uavs_about_countdown_state(cancelled=True)
                elif seconds > -0.5:
                    break
                else:
                    self._notify_uavs_about_countdown_state(seconds_left=-seconds)
                    last_seconds = seconds
        finally:
            # Cancel any countdowns that we may have started if the clock was
            # stopped or the authorization was revoked
            if not self._should_run_countdown:
                self._notify_uavs_about_countdown_state(cancelled=True)

    def _notify_uavs_about_countdown_state(
        self, seconds_left: float = 0, cancelled: bool = False
    ) -> None:
        assert self.app is not None
        countdown_signal = self.app.import_api("signals").get("show:countdown")
        countdown_signal.send(self, delay=seconds_left if not cancelled else None)

    def _start_uavs_if_needed(self) -> None:
        assert self.app is not None
        assert self._nursery is not None

        self._notify_uavs_about_countdown_state(seconds_left=0)

        uav_ids = (uav_id for uav_id in self._config.uav_ids if uav_id is not None)
        uavs_by_drivers = self.app.sort_uavs_by_drivers(uav_ids)
        for driver, uavs in uavs_by_drivers.items():
            results = driver.send_takeoff_signal(uavs, scheduled=True)
            self._nursery.start_soon(
                self._process_command_results_in_background, results, "start signals"
            )

    async def _process_command_results_in_background(
        self, results, what: str = "commands"
    ) -> None:
        try:
            with fail_after(5):
                results = await wait_for_dict_items(results)
        except TooSlowError:
            self.log.warning(
                f"Failed to send {what} to {len(results)} UAVs in 5 seconds"
            )
            return

        failed = [key for key, value in results.items() if isinstance(value, Exception)]
        if failed:
            failed = ", ".join([getattr(uav, "id", "-no-id-") for uav in failed])
            self.log.warning(f"Failed to send {what} to {failed}")


construct = DroneShowExtension
dependencies = ("clocks", "signals")
description = "Support for managing drone shows"
schema = {
    "properties": {
        "default_start_method": {
            "type": "string",
            "title": "Default start method for shows",
            "enum": [StartMethod.RC.value, StartMethod.AUTO.value],
            "default": StartMethod.RC.value,
            "options": {
                "enum_titles": [StartMethod.RC.describe(), StartMethod.AUTO.describe()],
            },
        },
        "point_of_no_return_seconds": {
            "type": "number",
            "title": "Point of no return for clock synchronization (seconds)",
            "description": (
                "The number of seconds elapsed on the show clock that acts as "
                'a "point of no return" threshold. The show clock will not '
                "be synchronized to an external timecode any more if it is "
                "running and it is beyond this time (in seconds). Stopping the "
                "external timecode will still stop the clock even if it is "
                "beyond the point of no return. Typically you want to set this "
                "to a negative value."
            ),
            "default": -12,
        },
        "rth_command_latency_ms": {
            "type": "integer",
            "title": "RTH command latency (milliseconds)",
            "description": (
                "How far ahead of the current show time the branch time of a "
                "certified RTH must be, so that the command reaches every "
                "selected drone before it. The server sends the first branch "
                "time of the show at least this far ahead."
            ),
            "minimum": 0,
            "default": DEFAULT_RTH_COMMAND_LATENCY_MS,
        },
    }
}
