"""Driver class for MAVLink-based drones."""

from __future__ import annotations

from collections import defaultdict, deque
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import partial
from logging import Logger
from math import inf, isfinite
from struct import pack
from time import monotonic, time
from typing import Any, NoReturn, Sequence

from colour import Color
from flockwave.concurrency import FutureCancelled, delayed
from flockwave.gps.time import datetime_to_gps_time_of_week, gps_time_of_week_to_utc
from flockwave.gps.vectors import (
    FlatEarthToGPSCoordinateTransformation,
    GPSCoordinate,
    VelocityNED,
)
from flockwave.spec.errors import FlockwaveErrorCode
from trio import (
    CancelScope,
    Event,
    Lock,
    TooSlowError,
    fail_after,
    move_on_after,
    open_nursery,
    sleep,
)
from trio_util import periodic

from flockwave.server.command_handlers import (
    create_calibration_command_handler,
    create_color_command_handler,
    create_parameter_command_handler,
    create_test_command_handler,
    create_version_command_handler,
)
from flockwave.server.errors import NotSupportedError
from flockwave.server.ext.rc import RCExtensionAPI
from flockwave.server.ext.show.config import AuthorizationScope
from flockwave.server.ext.show.takeoff import split_start_time
from flockwave.server.model.battery import BatteryInfo
from flockwave.server.model.commands import (
    Progress,
    ProgressEvents,
    ProgressEventsWithSuspension,
)
from flockwave.server.model.devices import DeviceTreeMutator
from flockwave.server.model.geofence import GeofenceConfigurationRequest, GeofenceStatus
from flockwave.server.model.gps import GPSFix
from flockwave.server.model.gps import GPSFixType as OurGPSFixType
from flockwave.server.model.log import FlightLog, FlightLogMetadata
from flockwave.server.model.preflight import PreflightCheckInfo, PreflightCheckResult
from flockwave.server.model.safety import SafetyConfigurationRequest
from flockwave.server.model.transport import TransportOptions
from flockwave.server.model.uav import (
    BulkParameterUploadResponse,
    UAVBase,
    UAVDriver,
    VersionInfo,
)
from flockwave.server.show import (
    ShowSpecification,
    get_altitude_reference_from_show_specification,
    get_coordinate_system_from_show_specification,
    get_geofence_configuration_from_show_specification,
    get_light_program_from_show_specification,
    get_trajectory_from_show_specification,
)
from flockwave.server.show.formats import SkybrushBinaryShowFile
from flockwave.server.show.gdm_upload import decode_gdm_upload_request
from flockwave.server.types import GCSLogMessageSender
from flockwave.server.utils import color_to_rgb8_triplet, to_uppercase_string
from flockwave.server.utils.generic import nop

from .accelerometer import AccelerometerCalibration
from .autopilots import ArduPilot, Autopilot, UnknownAutopilot
from .channel import Channel
from .compass import CompassCalibration
from .compassmot import CompassMotorInterferenceCalibration
from .enums import (
    ConnectionState,
    EKFStatusFlags,
    GPSFixType,
    MAVCommand,
    MAVDataStream,
    MAVFrame,
    MAVMessageType,
    MAVModeFlag,
    MAVParamError,
    MAVProtocolCapability,
    MAVResult,
    MAVSeverity,
    MAVState,
    MAVSysStatusSensor,
    MAVType,
    MotorTestOrder,
    MotorTestThrottleType,
    PositionTargetTypemask,
    RebootShutdownConditions,
    SkybrushUserCommand,
)
from .errors import (
    AutopilotNotIdentifiedError,
    MAVLinkExtensionError,
    ParameterNotFoundError,
)
from .ftp import MAVFTP
from .log_download import MAVLinkLogDownloader
from .packets import (
    DroneShowExecutionStage,
    DroneShowStatus,
    ShowScheduleStatus,
    authorization_scope_to_int,
    create_led_control_packet,
    create_rc_override_packet,
)
from .rssi import RSSIMode, rtcm_counter_to_rssi
from .schedule import ShowSchedule
from .show_slot import (
    SHOW_SLOT_VERSION,
    SHOW_SLOT_VERSION_PARAMETER,
    ShowUploadRefusedError,
    check_show_slot_version,
    write_show_slot,
)
from .types import (
    MAVLinkMessage,
    PacketBroadcastCollectorFn,
    PacketBroadcasterFn,
    PacketSenderFn,
    spec,
)
from .utils import (
    can_communicate_infer_from_heartbeat,
    log_id_for_uav,
    mavlink_version_number_to_semver,
)

__all__ = ("MAVLinkDriver",)


SEC_TO_USEC = 1000000
"""Conversion constant from seconds to microseconds."""

FORCE_MAGIC = 21196
"""Magic number to force an arming or disarming operation even if it is unsafe
to do so."""

_SUPERSEDED = "A newer command to the drone superseded this one"

AUTOPILOT_IDENTIFICATION_TIMEOUT = 3.0
"""Seconds a parameter access waits for the first heartbeat (sent at 1 Hz)
that names the autopilot of a UAV the server has just seen."""

SCALED_IMU_TYPES = (
    MAVMessageType.SCALED_IMU,
    MAVMessageType.SCALED_IMU2,
    MAVMessageType.SCALED_IMU3,
)
"""The messages that carry the readings of IMU 0, 1 and 2, temperature
included."""

IMU_TEMPERATURE_MAX_AGE = 5.0
"""Seconds after which an IMU temperature is stale. AVCopter's show telemetry
streams SCALED_IMU and SCALED_IMU2 at 1 Hz from boot; the server never asks."""

ARMED_HEARTBEAT_MAX_AGE = 3.0
"""Seconds after which the last heartbeat no longer tells whether the
autopilot is armed: three missed 1 Hz ArduPilot heartbeats, Control's default
"no telemetry" threshold."""

FLIGHT_MODE_CONFIRMATION_TIMEOUT = 1.5
"""Seconds after an accepted Hold, Land or Return to home within which the
drone's heartbeat must show the mode the command selects. ArduPilot sends a
heartbeat every second."""

FLIGHT_MODE_CONFIRMATION_SETTLE = 0.2
"""Seconds after the acknowledgment before a heartbeat counts as sent after the
mode change; an earlier one may have left the drone before the command was
processed."""

FLIGHT_MODE_CONFIRMATION_GIVE_UP = 3.0
"""Seconds after which a flight mode confirmation gives up waiting for a
heartbeat at all and lets the acknowledgment stand."""

REFUSAL_REASON_WAIT = 0.5
"""Seconds to wait for the STATUSTEXT that explains a refused command.
ArduPilot queues its text messages, so the reason may arrive after the
acknowledgment."""

STATUS_TEXT_HISTORY = 16

STATUS_TEXT_CHUNK_LENGTH = 50
"""Length of the text field of a STATUSTEXT message; a chunk this long may be
followed by more chunks of the same text."""

STATUS_TEXT_CHUNK_WAIT = 0.2
"""How long to wait, in seconds, for the next chunk of a refusal reason whose
last chunk was full."""
"""Number of recent STATUSTEXT messages kept per drone to explain refusals."""

EKF_STATUS_REPORT_MAX_AGE = 3.0
"""Seconds after which an EKF_STATUS_REPORT no longer describes the position
estimate of the drone."""

EKF_STATUS_REPORT_INTERVAL = 1.0
"""Seconds between the EKF_STATUS_REPORT messages the server asks for; the
drone show firmware does not stream them on its own."""

EKF_POSITION_TEST_RATIO_LIMIT = 1.0
"""Position test ratio (``pos_horiz_variance`` in EKF_STATUS_REPORT) above
which the EKF rejects the position fixes it receives."""

EKF_POSITION_REJECTED_REPORTS = 2
"""Number of consecutive EKF_STATUS_REPORT messages with a position test ratio
over the limit after which the position counts as lost."""

POSITION_LOST_LANDING_TEXTS = ("position lost", "position rejected", "ekf variance")
"""Beginnings of the STATUSTEXT messages (lowercase) with which an armed drone
reports that it lands because it lost its position: AVCopter's position-loss
landing ("Position lost ...: landing" when the fixes stop, "Position rejected
...: landing" when the EKF keeps rejecting them) and ArduCopter's EKF
failsafe."""

nan = float("nan")
""""Not a number" constant, used in some MAVLink messages to indicate a default
value."""


def transport_options_to_channel(options: TransportOptions | None) -> str:
    """Converts a transport options object sent by the user to a specific
    MAVLink channel that satisfies the transport options.

    We do not check whether the channel exists or not; it is the responsibility
    of the CommunicationManager to fall back to another channel if the specified
    channel is not open.
    """
    if options is not None and getattr(options, "channel", 0) > 0:
        return Channel.SECONDARY
    else:
        return Channel.PRIMARY


SECONDS_IN_HALF_WEEK = 302_400


def nearest_week(timestamp: float, now: float) -> float:
    """Moves a timestamp resolved in the current GPS week by a week if that
    puts it nearer to ``now``: a start across the week boundary is in the
    previous or the next week."""
    if timestamp - now > SECONDS_IN_HALF_WEEK:
        return timestamp - 2 * SECONDS_IN_HALF_WEEK
    if now - timestamp > SECONDS_IN_HALF_WEEK:
        return timestamp + 2 * SECONDS_IN_HALF_WEEK
    return timestamp


class MAVLinkDriver(UAVDriver["MAVLinkUAV"]):
    """Driver class for MAVLink-based drones."""

    assume_data_streams_configured: bool = False
    """Whether to assume that UAVs managed by this driver already have their
    MAVLink data streams configured appropriately. Used to skip the initialization
    part, which is useful if you have thousands of drones and you know that
    they are configured correctly.
    """

    autopilot_factory: Callable[[], Autopilot] | None = None
    """Factory function that returns a new Autopilot_ instance to be used by
    drones managed by this driver. `None` means to infer the autopilot type
    automatically from the heartbeat and the autopilot capabilities. Used to
    skip the extra messages associated with the process, which is useful if you
    have thousands of drones and you know which autopilot they are using.
    """

    broadcast_ack_timeout: float = 0.5
    """Number of seconds to wait for the acknowledgments of a broadcast command
    before sending it to each UAV that did not acknowledge it on its own
    address."""

    broadcast_packet: PacketBroadcasterFn
    """A function that should be called by the driver whenever it wants to
    broadcast a packet. The function must be called with the packet to send.
    """

    broadcast_packet_and_collect_replies: PacketBroadcastCollectorFn
    """A function that should be called by the driver whenever it wants to
    broadcast a packet and collect the replies of some UAVs to it.
    """

    create_device_tree_mutator: Callable[[], DeviceTreeMutator]
    """A function that should be called by the driver as a context manager
    whenever it wants to mutate the state of the device tree.
    """

    log: Logger
    """Logger to use to write log messages."""

    mandatory_custom_mode: int | None
    """Custom mode to switch drones to when they are seen for the first time."""

    run_in_background: Callable[[Callable[[], Awaitable[None]]], None]
    """A function that should be called by the driver whenever it wants to
    run an asynchronous function in the background.
    """

    send_packet: PacketSenderFn
    """A function that should be called by the driver whenever it wants to send
    a packet. The function must be called with the packet to send, and a pair
    formed by the medium via which the packet should be forwarded and the
    destination address in that medium.
    """

    show_schedule: ShowSchedule
    """The show start in cluster time, shared by every MAVLink network."""

    use_bulk_parameter_uploads: bool = False
    """Whether to use bulk parameter uploads instead of individual uploads if
    the autopilot supports bulk uploads.
    """

    def __init__(self, app=None):
        """Constructor.

        Parameters:
            app: the app in which the driver lives
        """
        super().__init__()

        self.app = app  # type: ignore

        self.autopilot_factory = None
        self.broadcast_packet = None  # type: ignore
        self.broadcast_packet_and_collect_replies = None  # type: ignore
        self.create_device_tree_mutator = None  # type: ignore
        self.log = None  # type: ignore
        self.mandatory_custom_mode = None
        self.run_in_background = None  # type: ignore
        self.send_packet = None  # type: ignore
        self.show_schedule = ShowSchedule()

        self._default_timeout = 2
        self._default_retries = 10
        self._flight_commands: dict[MAVLinkUAV, CancelScope] = {}

    async def broadcast_command_long(
        self,
        uavs: Sequence[MAVLinkUAV],
        command_id: int,
        param1: float = 0,
        param2: float = 0,
        param3: float = 0,
        param4: float = 0,
        param5: float = 0,
        param6: float = 0,
        param7: float = 0,
        *,
        channel: str = Channel.PRIMARY,
    ) -> dict[MAVLinkUAV, int]:
        """Broadcasts a MAVLink command once to all UAVs reachable on a given
        communication channel and collects the acknowledgments of the given
        UAVs.

        Args:
            uavs: the UAVs whose acknowledgments to collect
            command_id: the command to send
            param1: the first parameter of the command
            param2: the second parameter of the command
            param3: the third parameter of the command
            param4: the fourth parameter of the command
            param5: the fifth parameter of the command
            param6: the sixth parameter of the command
            param7: the seventh parameter of the command
            channel: the channel to send the command on

        Returns:
            the result (a ``MAV_RESULT``) that each UAV acknowledged the command
            with within `broadcast_ack_timeout` seconds; UAVs that did not
            acknowledge it are missing

        Raises:
            NotSupportedError: if the driver does not support broadcasting
        """
        if self.broadcast_packet_and_collect_replies is None:
            raise NotSupportedError("This driver does not support broadcasting")

        message = spec.command_long(
            command=command_id,
            param1=param1,
            param2=param2,
            param3=param3,
            param4=param4,
            param5=param5,
            param6=param6,
            param7=param7,
            confirmation=0,
            target_system=0,
            target_component=0,
        )
        acks = await self.broadcast_packet_and_collect_replies(
            message,
            uavs,
            ("COMMAND_ACK", {"command": command_id}),
            timeout=self.broadcast_ack_timeout,
            channel=channel,
        )
        return {uav: ack.result for uav, ack in acks.items()}

    def _results_of_broadcast(
        self,
        uavs: Sequence[MAVLinkUAV],
        acks: dict[MAVLinkUAV, int],
        description: str,
        send_single: Callable[[MAVLinkUAV], Awaitable[Any]],
        command: _BroadcastFlightCommand | None = None,
    ) -> dict[MAVLinkUAV, Any]:
        """Turns the acknowledgments of a broadcast command into the result
        of each UAV, and sends the command to each connected UAV that did not
        acknowledge it on its own address, waiting for its acknowledgment there
        as for any command sent to a single UAV.

        A UAV that did not acknowledge it and is no longer connected is not
        sent the command again: the server keeps the last address of every UAV
        it has heard, and a drone that went silent may since have been pointed
        at another ground computer, whose operator now flies it from that
        address.

        Args:
            uavs: the UAVs that the command was meant for
            acks: the result that each UAV acknowledged the broadcast with
            description: what the command does, for messages
            send_single: sends the command to a single UAV and waits for its
                acknowledgment
            command: the flight command that was broadcast, if it was one; it
                confirms the flight mode of each UAV that accepted it and
                explains the refusal of each UAV that refused it

        Returns:
            dictionary mapping each UAV to ``None`` if it accepted the command,
            to an error if it refused it or is not connected, and to an
            awaitable for the command sent to it on its own address if it did
            not acknowledge the broadcast. With `command`, a UAV that accepted
            or refused it may map to an awaitable that confirms the flight mode
            or explains the refusal.
        """
        results: dict[MAVLinkUAV, Any] = {}
        silent: list[MAVLinkUAV] = []
        gone: list[MAVLinkUAV] = []
        for uav in uavs:
            result = acks.get(uav)
            if result is None and not uav.is_connected:
                gone.append(uav)
                results[uav] = RuntimeError(
                    f"The drone did not acknowledge the {description} command "
                    "and is not connected, so it was not sent again"
                )
            elif result is None:
                silent.append(uav)
                results[uav] = send_single(uav)
            elif result == MAVResult.ACCEPTED:
                results[uav] = command.confirm(uav) if command else None
            elif result == MAVResult.UNSUPPORTED:
                results[uav] = NotSupportedError(
                    f"The drone does not support the {description} command"
                )
            else:
                error = RuntimeError(
                    f"The drone refused the {description} command "
                    f"({_mav_result_name(result)})"
                )
                results[uav] = command.explain(uav, error) if command else error

        if silent:
            self.log.warning(
                f"{len(silent)} of {len(uavs)} drones did not acknowledge the "
                f"broadcast {description} command, sending it to them on their "
                f"own addresses: {', '.join(uav.id for uav in silent)}"
            )
        if gone:
            self.log.warning(
                f"{len(gone)} of {len(uavs)} drones did not acknowledge the "
                f"broadcast {description} command and are not connected, so it "
                f"was not sent to them again: {', '.join(uav.id for uav in gone)}"
            )

        return results

    def _supersede_flight_command(self, uav: MAVLinkUAV) -> CancelScope:
        """Cancels the retries of the last flight command sent to the UAV and
        returns the cancel scope of the new one.
        """
        previous = self._flight_commands.get(uav)
        if previous is not None:
            previous.cancel()
        scope = self._flight_commands[uav] = CancelScope()
        return scope

    @contextmanager
    def _flight_command(self, uav: MAVLinkUAV) -> Iterator[None]:
        """Context of a flight command sent to a single UAV; a newer flight
        command to the same UAV cancels it, and the command then fails.
        """
        with self._supersede_flight_command(uav) as scope:
            yield
        if scope.cancelled_caught:
            raise RuntimeError(_SUPERSEDED)

    def _broadcast_flight_command(
        self,
        uavs: Sequence[MAVLinkUAV],
        send_single: Callable[[MAVLinkUAV], Awaitable[Any]],
        *,
        mode: str | None = None,
        description: str = "",
    ) -> _BroadcastFlightCommand:
        """Makes a flight command about to be broadcast to the given UAVs
        supersede the previous one of each UAV.

        Args:
            uavs: the UAVs the command is broadcast to
            send_single: sends the command to a single UAV and waits for its
                acknowledgment; used for the UAVs that do not acknowledge
                the broadcast
            mode: the flight mode that the command puts an ArduPilot drone in,
                if the mode of each armed drone that accepts it should be
                confirmed from its heartbeat
            description: what the command does, for messages
        """
        return _BroadcastFlightCommand(self, uavs, send_single, mode, description)

    async def _send_flight_command_single(
        self,
        uav: MAVLinkUAV,
        send: Callable[[], Awaitable[bool | None]],
        *,
        mode: str,
        description: str,
    ) -> None:
        """Sends a flight command that puts the UAV in a given flight mode, as
        a flight command to a single UAV: a newer one cancels it.

        A refusal fails with the reason the drone gave in a STATUSTEXT, and an
        accepted command to an armed ArduPilot drone fails if its heartbeat
        does not show the mode within `FLIGHT_MODE_CONFIRMATION_TIMEOUT`.

        Args:
            uav: the UAV to send the command to
            send: sends the command and waits for its acknowledgment; returns
                ``False`` or raises `RuntimeError` if the UAV refused it
            mode: the name of the flight mode the command selects
            description: what the command does, for messages
        """
        with self._flight_command(uav):
            since = monotonic()
            try:
                success = await send()
            except RuntimeError as ex:
                error: RuntimeError | None = ex
            else:
                error = (
                    RuntimeError(f"{description} command failed")
                    if success is False
                    else None
                )

            if error is not None:
                if isinstance(uav, MAVLinkUAV):
                    await uav.explain_refusal(error, since=since)
                raise error

            if isinstance(uav, MAVLinkUAV) and uav.can_confirm_flight_mode():
                await uav.confirm_flight_mode(
                    mode, since=since, description=description
                )

    def create_uav(self, id: str) -> "MAVLinkUAV":
        """Creates a new UAV that is to be managed by this driver.

        Parameters:
            id: the identifier of the UAV to create

        Returns:
            MAVLinkUAV: an appropriate MAVLink UAV object
        """
        assert self.app is not None

        uav = MAVLinkUAV(id, driver=self)
        uav.notify_updated = partial(self.app.request_to_send_UAV_INF_message_for, [id])
        uav.send_log_message_to_gcs = partial(
            self.app.request_to_send_SYS_MSG_message, sender=id
        )
        return uav

    def get_time_boot_ms(self) -> int:
        """Returns a monotonic "time since boot" timestamp in milliseconds that
        can be used in MAVLink messages.
        """
        return int(monotonic() * 1000)

    handle_command_calib = create_calibration_command_handler(
        ("accel", "baro", "compass", "compassmot", "gyro", "level")
    )
    handle_command_color = create_color_command_handler()
    handle_command_param = create_parameter_command_handler(
        name_validator=to_uppercase_string
    )
    handle_command_test = create_test_command_handler(
        ("camera", "motor", "led", "pyro")
    )
    handle_command_version = create_version_command_handler()

    async def handle_command_mode(self, uav: "MAVLinkUAV", mode: str | None = None):
        """Returns or sets the (custom) flight mode of the UAV.

        Parameters:
            mode: the name of the mode to set
        """
        if mode is None:
            return getattr(uav.status, "mode", "unknown mode")
        else:
            with self._flight_command(uav):
                await uav.set_mode(mode)
            return f"Mode changed to {mode!r}"

    async def handle_command_servo(
        self, uav: "MAVLinkUAV", servo: int | str, value: int | str
    ):
        """Sets the value of a servo channel on the UAV.

        Parameters:
            servo: the servo channel to set (1-based)
            value: the value to set for the servo channel as a raw PWM value
        """
        servo = int(servo)
        value = int(value)
        await uav.set_servo(servo, value)
        return f"Servo {servo} set to {value}"

    async def handle_command_show(self, uav: "MAVLinkUAV", command: str | None = None):
        """Allows the user to remove the current show file.

        Parameters:
            command: must be 'remove' to remove the current show
        """
        if command is None:
            raise RuntimeError(
                "Missing subcommand; add 'remove' to remove the current show."
            )
        elif command in ("clear", "remove"):
            await uav.remove_show()
            return "Show removed."
        else:
            raise RuntimeError(f"Unknown subcommand: {command!r}")

    async def handle_command___show_upload(
        self, uav: "MAVLinkUAV", *, show: ShowSpecification
    ):
        """Handles a drone show upload request for the given UAV.

        This is a temporary solution until we figure out something that is
        more sustainable in the long run.

        Parameters:
            show: the show data for a single UAV
        """
        try:
            await uav.upload_show(show)
        except TooSlowError as ex:
            self.log.error(str(ex), extra={"id": log_id_for_uav(uav)})
            raise
        except Exception as ex:
            self.log.error(str(ex), extra={"id": log_id_for_uav(uav)})
            raise

    async def handle_command___gdm_upload(
        self,
        uav: "MAVLinkUAV",
        *,
        gdmb: str,
        showHash: str,  # noqa: N803 (Flockwave keyword argument)
        config: ShowSpecification,
    ):
        """Handles a `.gdm` show upload request for the given UAV.

        The `.gdmb` arrives precompiled and certified by the trajectory engine;
        it is validated (AxioStack `contracts/gdm-format.md` §7.1) but never
        re-encoded. The show frame and the geofence are configured exactly as
        for `__show_upload`.

        Parameters:
            gdmb: the UAV's `.gdmb` payload, base64-encoded
            showHash: the show hash of the `.gdm`, as 64 hexadecimal digits;
                the `.gdmb` header must carry the same hash
            config: the show-level settings of `__show_upload` that do not
                come from the show file: `coordinateSystem`, `amslReference`,
                `geofence` and `mission`
        """
        try:
            data, summary = decode_gdm_upload_request(gdmb, showHash)
            await uav.upload_gdm_show(data, config)
        except Exception as ex:
            self.log.error(str(ex), extra={"id": log_id_for_uav(uav)})
            raise

        return (
            f"Uploaded .gdmb ({summary.size} bytes, show "
            f"{summary.show_hash.hex()[:12]})"
        )

    async def handle_command___fc_log_collect(
        self, uav: "MAVLinkUAV", **kwds: Any
    ) -> AsyncIterator[Progress | dict[str, object]]:
        """Collects verified flight-controller logs into a directory on the
        server host. See ``axio-fc-logs collect --help`` for the arguments.
        """
        from .log_collection.server import collect_progress

        async for item in collect_progress(uav, **kwds):
            yield item

    async def send_command_int(
        self,
        target: "MAVLinkUAV",
        command_id: int,
        param1: float = 0,
        param2: float = 0,
        param3: float = 0,
        param4: float = 0,
        x: int = 0,
        y: int = 0,
        z: float = 0,
        *,
        frame: MAVFrame = MAVFrame.GLOBAL,
        timeout: float | None = None,
        retries: int | None = None,
    ) -> bool:
        """Sends a MAVLink command to a given UAV and waits for an acknowlegment.
        Parameters 5 and 6 are integers; everything else is a float.

        Parameters:
            target: the UAV to send the command to
            param1: the first parameter of the command
            param2: the second parameter of the command
            param3: the third parameter of the command
            param4: the fourth parameter of the command
            x: the fifth parameter of the command
            y: the sixth parameter of the command
            z: the seventh parameter of the command
            frame: the reference frame of the coordinates transmitted in the command
            timeout: command timeout in seconds; `None` means to use the default
                timeout for the driver. Retries will be attempted if no response
                arrives to the command within the given time interval
            retries: maximum number of retries for the command (not counting the
                initial attempt); `None` means to use the default retry count
                for the driver.

        Returns:
            True if the command was sent successfully and a positive acknowledgment
            (`MAV_RESULT_ACCEPTED`) was received in time, False if the command
            was sent successfully and the response was not `MAV_RESULT_ACCEPTED`
            and not `MAV_RESULT_UNSUPPORTED`. An exception will be thrown if no
            acknowledgment is received in time (even after resending).

        Raises:
            TooSlowError: if the UAV failed to respond in time, even after
                re-sending the command as needed
            NotSupportedError: if the command is not supported by the UAV (i.e.
                we received a response with `MAV_RESULT_UNSUPPORTED`)
        """
        if timeout is None or timeout <= 0:
            timeout = self._default_timeout
        if retries is None or retries < 0:
            retries = self._default_retries

        result = None

        while retries >= 0:
            try:
                with fail_after(timeout):
                    message = spec.command_int(
                        frame=frame,
                        command=command_id,
                        current=0,
                        autocontinue=0,
                        param1=param1,
                        param2=param2,
                        param3=param3,
                        param4=param4,
                        x=x,
                        y=y,
                        z=z,
                    )
                    response = await self.send_packet(
                        message,
                        target,
                        wait_for_response=("COMMAND_ACK", {"command": command_id}),
                    )
                    assert response is not None
                    result = response.result
                    break
            except TooSlowError:
                retries -= 1

        if result is None:
            raise TooSlowError(f"No response received for command {command_id} in time")

        if result == MAVResult.UNSUPPORTED:
            raise NotSupportedError

        return result == MAVResult.ACCEPTED

    async def send_command_long(
        self,
        target: "MAVLinkUAV",
        command_id: int,
        param1: float = 0,
        param2: float = 0,
        param3: float = 0,
        param4: float = 0,
        param5: float = 0,
        param6: float = 0,
        param7: float = 0,
        *,
        timeout: float | None = None,
        retries: int | None = None,
        channel: str = Channel.PRIMARY,
        allow_in_progress: bool = False,
    ) -> bool:
        """Sends a MAVLink command to a given UAV and waits for an acknowlegment.

        Parameters:
            target: the UAV to send the command to
            param1: the first parameter of the command
            param2: the second parameter of the command
            param3: the third parameter of the command
            param4: the fourth parameter of the command
            param5: the fifth parameter of the command
            param6: the sixth parameter of the command
            param7: the seventh parameter of the command
            timeout: command timeout in seconds; `None` means to use the default
                timeout for the driver. Retries will be attempted if no response
                arrives to the command within the given time interval
            retries: maximum number of retries for the command (not counting the
                initial attempt); `None` means to use the default retry count
                for the driver.
            channel: the channel to send the command on
            allow_in_progress: whether to treat MAVResult.IN_PROGRESS as a
                result value indicating success.

        Returns:
            True if the command was sent successfully and a positive acknowledgment
            (`MAV_RESULT_ACCEPTED`) was received in time, False if the command
            was sent successfully and the response was not `MAV_RESULT_ACCEPTED`
            and not `MAV_RESULT_UNSUPPORTED`. An exception will be thrown if no
            acknowledgment is received in time (even after resending).

        Raises:
            TooSlowError: if the UAV failed to respond in time, even after
                re-sending the command as needed
            NotSupportedError: if the command is not supported by the UAV (i.e.
                we received a response with `MAV_RESULT_UNSUPPORTED`)
        """
        if channel != Channel.PRIMARY:
            # We allow and expect ACKs only on the primary channel; the backup
            # channel is assumed to be one-way only so we fall back to the
            # non-ACKed version
            await self.send_command_long_without_ack(
                target,
                command_id,
                param1,
                param2,
                param3,
                param4,
                param5,
                param6,
                param7,
                timeout=timeout,
                channel=channel,
            )

            # Pretend that we have received an ACK
            return True

        if timeout is None or timeout <= 0:
            timeout = self._default_timeout
        if retries is None or retries < 0:
            retries = self._default_retries

        confirmation = 0
        result = None

        while retries >= 0:
            try:
                with fail_after(timeout):
                    message = spec.command_long(
                        command=command_id,
                        param1=param1,
                        param2=param2,
                        param3=param3,
                        param4=param4,
                        param5=param5,
                        param6=param6,
                        param7=param7,
                        confirmation=confirmation,
                    )
                    response = await self.send_packet(
                        message,
                        target,
                        wait_for_response=("COMMAND_ACK", {"command": command_id}),
                        channel=channel,
                    )
                    assert response is not None
                    result = response.result
                    break
            except TooSlowError:
                retries -= 1
                confirmation = 1

        if result is None:
            raise TooSlowError(f"No response received for command {command_id} in time")

        if result == MAVResult.UNSUPPORTED:
            raise NotSupportedError

        return result == MAVResult.ACCEPTED or (
            allow_in_progress and result == MAVResult.IN_PROGRESS
        )

    async def send_command_long_without_ack(
        self,
        target: "MAVLinkUAV",
        command_id: int,
        param1: float = 0,
        param2: float = 0,
        param3: float = 0,
        param4: float = 0,
        param5: float = 0,
        param6: float = 0,
        param7: float = 0,
        *,
        timeout: float | None = None,
        channel: str = Channel.PRIMARY,
    ) -> None:
        """Sends a MAVLink command to a given UAV, without waiting for an
        acknowledgment.

        This function may be useful in one-way radio links where the UAV has
        no way to respond.

        Parameters:
            target: the UAV to send the command to
            param1: the first parameter of the command
            param2: the second parameter of the command
            param3: the third parameter of the command
            param4: the fourth parameter of the command
            param5: the fifth parameter of the command
            param6: the sixth parameter of the command
            param7: the seventh parameter of the command
            timeout: timeout in seconds for _sending_ the command; `None` means
                to use the default timeout for the driver
            channel: the channel to send the command on

        Raises:
            TooSlowError: if the link to the UAV failed to send the command in
                time, even after re-sending the command as needed
        """
        if timeout is None or timeout <= 0:
            timeout = self._default_timeout

        sent = False

        try:
            with fail_after(timeout):
                message = spec.command_long(
                    command=command_id,
                    param1=param1,
                    param2=param2,
                    param3=param3,
                    param4=param4,
                    param5=param5,
                    param6=param6,
                    param7=param7,
                    confirmation=0,
                )
                await self.send_packet(message, target, channel=channel)
                sent = True
        except TooSlowError:
            pass

        if not sent:
            raise TooSlowError(f"failed to send command {command_id} in time")

    async def send_packet_with_retries(
        self,
        spec,
        target,
        *,
        wait_for_response=None,
        wait_for_one_of=None,
        timeout: float | None = None,
        retries: int | None = None,
        channel: str = Channel.PRIMARY,
    ) -> MAVLinkMessage:
        """Sends a packet to the given target UAV, waiting for a matching reply
        packet and re-sending the packet a given number of times when no
        response arrives in time.

        Parameters:
            spec: the specification of the MAVLink message to send
            target: the UAV to send the message to
            wait_for_response: when not `None`, specifies a MAVLink message to
                wait for as a response. The message specification will be
                matched with all incoming MAVLink messages that have the same
                type as the type in the specification; all parameters of the
                incoming message must be equal to the template specified in
                this argument to accept it as a response. The source system of
                the MAVLink message must also be equal to the system ID of the
                UAV where this message was sent.
            timeout: timeout in seconds; `None` means to use the default
                timeout for the driver. Retries will be attempted if no response
                arrives to the packet within the given time interval
            retries: maximum number of retries for the packet (not counting the
                initial attempt); `None` means to use the default retry count
                for the driver.
            channel: the channel to send the packet on

        Raises:
            TooSlowError: if the UAV failed to respond in time
        """
        if timeout is None or timeout <= 0:
            timeout = self._default_timeout
        if retries is None or retries < 0:
            retries = self._default_retries

        response = None

        while retries >= 0:
            try:
                with fail_after(timeout):
                    if wait_for_response is not None:
                        response = await self.send_packet(
                            spec,
                            target,
                            wait_for_response=wait_for_response,
                            channel=channel,
                        )
                    elif wait_for_one_of is not None:
                        response = await self.send_packet(
                            spec,
                            target,
                            wait_for_one_of=wait_for_one_of,
                            channel=channel,
                        )
                    else:
                        raise RuntimeError(
                            "At least one of 'wait_for_response' and 'wait_for_one_of' "
                            "must be provided"
                        )
                    break
            except TooSlowError:
                retries -= 1

        if response is None:
            raise TooSlowError("No response received for the outbound packet in time")

        return response

    async def _enter_low_power_mode_broadcast(
        self,
        uavs: list[MAVLinkUAV],
        *,
        transport: TransportOptions | None = None,
    ) -> dict[MAVLinkUAV, Any]:
        channel = transport_options_to_channel(transport)
        acks = await self.broadcast_command_long(
            uavs,
            MAVCommand.PREFLIGHT_REBOOT_SHUTDOWN,
            param1=126,  # request low power mode
            channel=channel,
        )
        return self._results_of_broadcast(
            uavs,
            acks,
            "low-power mode",
            partial(self._enter_low_power_mode_single, transport=transport),
        )

    async def _enter_low_power_mode_single(
        self, uav: "MAVLinkUAV", *, transport: TransportOptions | None = None
    ) -> None:
        # Effectively the same as shutdown, but without the attempt to stop the
        # motors (so drones where the motors are running will not be affected)
        channel = transport_options_to_channel(transport)
        if not await self.send_command_long(
            uav,
            MAVCommand.PREFLIGHT_REBOOT_SHUTDOWN,
            126,  # request low power mode
            channel=channel,
        ):
            raise RuntimeError("Failed to request low-power mode from autopilot")

    async def get_log(
        self, uav: "MAVLinkUAV", log_id: str
    ) -> ProgressEvents[FlightLog | None]:
        try:
            log_number = int(log_id)
        except ValueError:
            raise RuntimeError(f"Invalid log ID: {log_id!r}") from None

        async for maybe_log_or_progress in uav.log_downloader.get_log(log_number):
            if maybe_log_or_progress is None:
                raise RuntimeError(f"No log with the given ID: {log_number!r}")
            else:
                yield maybe_log_or_progress

    async def _get_log_list_single(self, uav: "MAVLinkUAV") -> list[FlightLogMetadata]:
        return await uav.log_downloader.get_log_list()

    async def _get_parameter_single(self, uav: "MAVLinkUAV", name: str) -> float:
        return await uav.get_parameter(name)

    def _request_preflight_report_single(self, uav: "MAVLinkUAV") -> PreflightCheckInfo:
        return uav.preflight_status

    async def _request_version_info_single(self, uav: "MAVLinkUAV") -> VersionInfo:
        return await uav.get_version_info()

    async def _resume_from_low_power_mode_broadcast(
        self,
        uavs: list[MAVLinkUAV],
        *,
        transport: TransportOptions | None = None,
    ) -> dict[MAVLinkUAV, Any]:
        # This is not supported by standard MAVLink so it relies on a custom
        # protocol extension
        channel = transport_options_to_channel(transport)
        acks = await self.broadcast_command_long(
            uavs,
            MAVCommand.PREFLIGHT_REBOOT_SHUTDOWN,
            param1=127,  # resume autopilot
            channel=channel,
        )
        return self._results_of_broadcast(
            uavs,
            acks,
            "wake-up",
            partial(self._resume_from_low_power_mode_single, transport=transport),
        )
        # TODO(ntamas): shall we notify all the UAVs that they are about to
        # be resumed (i.e. _notify_rebooted_by_us())?

    async def _resume_from_low_power_mode_single(
        self, uav: "MAVLinkUAV", *, transport: TransportOptions | None = None
    ) -> None:
        # This is not supported by standard MAVLink so it relies on a custom
        # protocol extension
        channel = transport_options_to_channel(transport)
        if not await self.send_command_long(
            uav,
            MAVCommand.PREFLIGHT_REBOOT_SHUTDOWN,
            127,  # resume autopilot
            channel=channel,
        ):
            raise RuntimeError("Failed to wake up autopilot from low-power mode")
        uav._notify_rebooted_by_us()

    async def _send_fly_to_target_signal_single(
        self, uav: "MAVLinkUAV", target: GPSCoordinate
    ) -> None:
        with self._flight_command(uav):
            await uav.fly_to(target)

    async def _send_hover_signal_broadcast(
        self, uavs: list[MAVLinkUAV], *, transport=None
    ) -> dict[MAVLinkUAV, Any]:
        channel = transport_options_to_channel(transport)

        # A drone that is already in GUIDED, for instance on its way to a "fly to"
        # target, ignores a request for GUIDED: hold it on its own address, at
        # the same time as the broadcast so it does not wait for the others
        guided = [uav for uav in uavs if uav.is_in_flight_mode("guided")]
        others = [uav for uav in uavs if uav not in guided]
        results: dict[MAVLinkUAV, Any] = {}

        async def hold(uav: MAVLinkUAV) -> None:
            try:
                await self._send_hover_signal_single(uav, transport=transport)
            except Exception as ex:
                results[uav] = ex
            else:
                results[uav] = None

        # TODO(ntamas): HACK HACK HACK This won't work for a PixHawk as we are
        # hardcoding the ArduCopter mode numbers here. If we wanted to do this
        # properly, we would not be able to broadcast because different UAVs
        # may have different autopilots and the mode numbers might be different.
        # GUIDED (4) without a target stops the drone and keeps its place and
        # altitude without reading the RC sticks. BRAKE lets a drone that was
        # nearly still drift away; POSHOLD follows a throttle stick left at the
        # bottom down to the floor.
        base_mode, mode, submode = MAVModeFlag.CUSTOM_MODE_ENABLED, 4, 0

        command = self._broadcast_flight_command(
            others,
            partial(self._send_hover_signal_single, transport=transport),
            mode="guided",
            description="Hold position",
        )
        async with open_nursery() as nursery:
            for uav in guided:
                nursery.start_soon(hold, uav)
            acks = await self.broadcast_command_long(
                others,
                MAVCommand.DO_SET_MODE,
                param1=float(base_mode),
                param2=float(mode),
                param3=float(submode),
                channel=channel,
            )
        results.update(
            self._results_of_broadcast(
                others, acks, "hold position", command.retry, command
            )
        )
        return results

    async def _send_hover_signal_single(
        self, uav: "MAVLinkUAV", *, transport=None
    ) -> None:
        channel = transport_options_to_channel(transport)
        await self._send_flight_command_single(
            uav,
            partial(uav.hold_position, channel=channel),
            mode="guided",
            description="Hold position",
        )

    async def _send_landing_signal_broadcast(
        self, uavs: list[MAVLinkUAV], *, transport=None
    ) -> dict[MAVLinkUAV, Any]:
        channel = transport_options_to_channel(transport)
        command = self._broadcast_flight_command(
            uavs,
            partial(self._send_landing_signal_single, transport=transport),
            mode="land",
            description="Landing",
        )
        acks = await self.broadcast_command_long(
            uavs, MAVCommand.NAV_LAND, channel=channel
        )
        return self._results_of_broadcast(uavs, acks, "land", command.retry, command)

    async def _send_landing_signal_single(
        self, uav: "MAVLinkUAV", *, transport=None
    ) -> None:
        channel = transport_options_to_channel(transport)
        await self._send_flight_command_single(
            uav,
            partial(self.send_command_long, uav, MAVCommand.NAV_LAND, channel=channel),
            mode="land",
            description="Landing",
        )

    async def _send_light_or_sound_emission_signal_broadcast(
        self,
        uavs: list[MAVLinkUAV],
        signals: list[str],
        duration: int,
        *,
        transport=None,
    ) -> None:
        channel = transport_options_to_channel(transport)

        if "light" in signals:
            message = create_led_control_packet(broadcast=True)
            await self.broadcast_packet(message, channel=channel)

    async def _send_light_or_sound_emission_signal_single(
        self, uav: "MAVLinkUAV", signals: list[str], duration: int, *, transport=None
    ) -> None:
        channel = transport_options_to_channel(transport)

        if "light" in signals:
            message = create_led_control_packet()
            await self.send_packet(message, uav, channel=channel)

    async def _send_motor_start_stop_signal_broadcast(
        self,
        uavs: list[MAVLinkUAV],
        start: bool,
        force: bool = False,
        *,
        transport=None,
    ) -> dict[MAVLinkUAV, Any]:
        channel = transport_options_to_channel(transport)
        retry = self._broadcast_flight_command(
            uavs,
            partial(
                self._send_motor_start_stop_signal_single,
                start=start,
                force=force,
                transport=transport,
            ),
        )
        acks = await self.broadcast_command_long(
            uavs,
            MAVCommand.COMPONENT_ARM_DISARM,
            1 if start else 0,
            FORCE_MAGIC if force else 0,
            channel=channel,
        )
        return self._results_of_broadcast(
            uavs, acks, "arm" if start else "disarm", retry.retry
        )

    async def _send_motor_start_stop_signal_single(
        self, uav: "MAVLinkUAV", start: bool, force: bool = False, *, transport=None
    ) -> None:
        channel = transport_options_to_channel(transport)
        with self._flight_command(uav):
            if start:
                await uav.arm(force=force, channel=channel)
            else:
                await uav.disarm(force=force, channel=channel)

    async def _send_reset_signal_broadcast(
        self, uavs: list[MAVLinkUAV], component, *, transport=None
    ) -> dict[MAVLinkUAV, Any]:
        channel = transport_options_to_channel(transport)

        if not component:
            # Resetting all the UAVs, this is supported
            acks = await self.broadcast_command_long(
                uavs,
                MAVCommand.PREFLIGHT_REBOOT_SHUTDOWN,
                1,  # reboot autopilot
                channel=channel,
            )
            # TODO(ntamas): shall we notify all the UAVs that they are about to
            # be rebooted (i.e. _notify_rebooted_by_us())?
            return self._results_of_broadcast(
                uavs,
                acks,
                "reboot",
                partial(
                    self._send_reset_signal_single,
                    component=component,
                    transport=transport,
                ),
            )
        else:
            # No per-component resets are implemented yet
            raise RuntimeError(f"Resetting {component!r} is not supported")

    async def _send_reset_signal_single(
        self, uav: "MAVLinkUAV", component: str, *, transport=None
    ) -> None:
        channel = transport_options_to_channel(transport)

        if not component:
            # Resetting the whole UAV, this is supported
            await uav.reboot(channel=channel)
        else:
            # No per-component resets are implemented on this UAV yet
            raise RuntimeError(f"Resetting {component!r} is not supported")

    async def _send_return_to_home_signal_broadcast(
        self, uavs: list[MAVLinkUAV], *, transport=None
    ) -> dict[MAVLinkUAV, Any]:
        channel = transport_options_to_channel(transport)
        command = self._broadcast_flight_command(
            uavs,
            partial(self._send_return_to_home_signal_single, transport=transport),
            mode="rth",
            description="Return to home",
        )
        acks = await self.broadcast_command_long(
            uavs, MAVCommand.NAV_RETURN_TO_LAUNCH, channel=channel
        )
        return self._results_of_broadcast(
            uavs, acks, "return to home", command.retry, command
        )

    async def _send_return_to_home_signal_single(
        self, uav: "MAVLinkUAV", *, transport=None
    ) -> None:
        channel = transport_options_to_channel(transport)
        await self._send_flight_command_single(
            uav,
            partial(
                self.send_command_long,
                uav,
                MAVCommand.NAV_RETURN_TO_LAUNCH,
                channel=channel,
            ),
            mode="rth",
            description="Return to home",
        )

    async def _send_shutdown_signal_broadcast(
        self, uavs: list[MAVLinkUAV], *, transport=None
    ) -> dict[MAVLinkUAV, Any]:
        channel = transport_options_to_channel(transport)
        retry = self._broadcast_flight_command(
            uavs, partial(self._send_shutdown_signal_single, transport=transport)
        )
        disarm_acks = await self.broadcast_command_long(
            uavs,
            MAVCommand.COMPONENT_ARM_DISARM,
            0,
            FORCE_MAGIC,
            channel=channel,
        )
        shutdown_acks = await self.broadcast_command_long(
            uavs,
            MAVCommand.PREFLIGHT_REBOOT_SHUTDOWN,
            2,  # shutdown autopilot
            param6=RebootShutdownConditions.FORCE,
            channel=channel,
        )

        # A drone that missed either broadcast gets both on its own address
        acks = {
            uav: shutdown_acks[uav]
            if disarm_acks[uav] == MAVResult.ACCEPTED
            else disarm_acks[uav]
            for uav in uavs
            if uav in disarm_acks and uav in shutdown_acks
        }
        return self._results_of_broadcast(uavs, acks, "shutdown", retry.retry)

    async def _send_shutdown_signal_single(
        self, uav: "MAVLinkUAV", *, transport=None
    ) -> None:
        channel = transport_options_to_channel(transport)
        with self._flight_command(uav):
            await uav.disarm(force=True, channel=channel)
            success = await self.send_command_long(
                uav,
                MAVCommand.PREFLIGHT_REBOOT_SHUTDOWN,
                2,  # shutdown autopilot
                param6=RebootShutdownConditions.FORCE,
                channel=channel,
            )
        if not success:
            raise RuntimeError("Failed to send shutdown command to autopilot")

    async def _send_takeoff_signal_single(
        self, uav: "MAVLinkUAV", *, scheduled: bool = False, transport=None
    ) -> None:
        if scheduled:
            # Ignore this; scheduled takeoffs are managed by the ScheduledTakeoffManager
            return

        channel = transport_options_to_channel(transport)
        with self._flight_command(uav):
            await uav.arm(channel=channel)

            # Wait a bit to give the autopilot some time to start the motors,
            # just in case. Not sure whether this is needed.
            await sleep(0.1)

            await uav.takeoff_to_relative_altitude(2.5, channel=channel)

    async def _set_parameter_single(
        self, uav: "MAVLinkUAV", name: str, value: Any
    ) -> float:
        try:
            value_as_float = float(value)
        except ValueError:
            raise RuntimeError(f"Value of parameter {name!r} must be numeric") from None
        return await uav.set_parameter(name, value_as_float)

    async def _set_parameters_single(
        self, uav: "MAVLinkUAV", parameters: dict[str, Any]
    ) -> ProgressEvents[BulkParameterUploadResponse]:
        # Outside both paths' per-batch and per-parameter error handling, so
        # the client gets the reason ("not identified yet, retry").
        if parameters:
            await uav._wait_for_autopilot_identification()
        if self.use_bulk_parameter_uploads:
            parameters_as_float = {}
            for name, value in parameters.items():
                try:
                    value_as_float = float(value)
                except ValueError:
                    raise RuntimeError(
                        f"Value of parameter {name!r} must be numeric"
                    ) from None
                parameters_as_float[name] = value_as_float

            try:
                await uav.set_parameters(parameters_as_float)
            except Exception:
                if self.log:
                    self.log.exception("Failed to set parameters")
                yield {"success": False}
            else:
                yield {"success": True}

        else:
            async for event in super()._set_parameters_single(uav, parameters):
                yield event


def _require_finite(name: str, value: float) -> None:
    if not isfinite(value):
        raise RuntimeError(f"Value of parameter {name!r} must be finite")


def _mav_result_name(result: int) -> str:
    """Returns the name of a ``MAV_RESULT`` value for messages."""
    try:
        return MAVResult(result).name
    except ValueError:
        return f"result {result}"


def _require_float32(name: str, value: float) -> None:
    """A MAVLink parameter travels as a 32-bit float; a value outside that
    range cannot be sent, nor compared with what the vehicle reports."""
    try:
        pack("<f", value)
    except OverflowError:
        raise RuntimeError(
            f"Value of parameter {name!r} does not fit a MAVLink parameter"
        ) from None


def _same_wire_value(received: float, sent: float) -> bool:
    """Whether two PARAM_VALUE floats are the same 32-bit wire value."""
    return pack("<f", received) == pack("<f", sent)


def _param_value_matcher(
    param_id: bytes, encoded_value: float
) -> Callable[[MAVLinkMessage], bool]:
    """Matches a PARAM_VALUE that reports ``encoded_value`` for ``param_id``."""
    name = param_id.decode("utf-8", errors="replace")

    def matches(message: MAVLinkMessage) -> bool:
        return message.param_id == name and _same_wire_value(
            message.param_value, encoded_value
        )

    return matches


class _BroadcastFlightCommand:
    """A flight command about to be broadcast to some UAVs. It supersedes the
    previous flight command of each of them when it is created, and decides
    what happens to each UAV after the acknowledgments of the broadcast arrived.
    """

    def __init__(
        self,
        driver: MAVLinkDriver,
        uavs: Sequence[MAVLinkUAV],
        send_single: Callable[[MAVLinkUAV], Awaitable[Any]],
        mode: str | None,
        description: str,
    ):
        self._driver = driver
        self._issued = {uav: driver._supersede_flight_command(uav) for uav in uavs}
        self._send_single = send_single
        self._mode = mode
        self._description = description
        self.sent_at = monotonic()
        """When the command was broadcast; a heartbeat or STATUSTEXT older than
        this cannot be a response to it."""

    def _is_current(self, uav: MAVLinkUAV) -> bool:
        return self._driver._flight_commands.get(uav) is self._issued[uav]

    async def retry(self, uav: MAVLinkUAV) -> Any:
        """Sends the command to a UAV that did not acknowledge the broadcast,
        on its own address; fails without sending anything to a UAV that was
        sent a newer flight command since.
        """
        if not self._is_current(uav):
            raise RuntimeError(_SUPERSEDED)
        return await self._send_single(uav)

    def confirm(self, uav: MAVLinkUAV) -> Awaitable[None] | None:
        """Returns an awaitable that confirms the flight mode of a UAV that
        accepted the broadcast, or ``None`` if there is nothing to confirm.
        """
        if (
            self._mode is None
            or not isinstance(uav, MAVLinkUAV)
            or not uav.can_confirm_flight_mode()
        ):
            return None
        return self._confirm(uav, self._mode)

    async def _confirm(self, uav: MAVLinkUAV, mode: str) -> None:
        # A newer flight command to the UAV cancels the confirmation: the
        # drone is then expected to leave the mode of this one
        scope = self._issued[uav]
        with scope:
            await uav.confirm_flight_mode(
                mode, since=self.sent_at, description=self._description
            )
        if scope.cancelled_caught or not self._is_current(uav):
            raise RuntimeError(_SUPERSEDED)

    def explain(self, uav: MAVLinkUAV, error: Exception) -> Any:
        """Returns the result of a UAV that refused the broadcast: an awaitable
        that fails with the error and the reason the drone gave, or the error
        itself if the UAV cannot give one.
        """
        if not isinstance(uav, MAVLinkUAV):
            return error
        return uav.explain_refusal(error, since=self.sent_at)


@dataclass
class MAVLinkMessageRecord:
    """Simple object holding a pair of a MAVLink message and the corresponding
    monotonic timestamp when the message was observed.
    """

    message: MAVLinkMessage = None
    timestamp: float = 0

    @property
    def age(self) -> float:
        """Returns the number of seconds elapsed since the record was updated
        the last time.
        """
        return monotonic() - self.timestamp

    def update(self, message: MAVLinkMessage) -> None:
        """Updates the record with a new MAVLink message."""
        self.message = message
        self.timestamp = monotonic()


class MAVLinkUAV(UAVBase[MAVLinkDriver]):
    """Subclass for UAVs created by the driver for MAVLink-based drones."""

    notify_updated: Callable[[], None]
    send_log_message_to_gcs: GCSLogMessageSender

    _accelerometer_calibration: AccelerometerCalibration | None = None
    """Accelerometer calibration status of the drone, constructed lazily.

    Use the `accelerometer_calibration` getter to access this property; this
    will ensure that the accelerometer calibration status object is created
    on-demand.
    """

    _battery: BatteryInfo
    """Battery status of the drone"""

    _compass_calibration: CompassCalibration | None = None
    """Compass calibration status of the drone, constructed lazily.

    Use the `compass_calibration` getter to access this property; this will
    ensure that the compass calibration status object is created on-demand.
    """

    _compass_motor_interference_calibration: (
        CompassMotorInterferenceCalibration | None
    ) = None
    """Compass motor interference calibration status of the drone, constructed lazily.

    Use the `compass_motor_interference_calibration` getter to access this
    property; this will ensure that the compass motor interference calibration
    status object is created on-demand.
    """

    _connected_event: Event
    """Event that is emitted when the connection state of the UAV becomes
    connected.
    """

    _connection_state: ConnectionState = ConnectionState.DISCONNECTED
    """State of the connection to this drone."""

    _gps_fix: GPSFix
    """Current GPS fix status and position accuracy of the drone."""

    _last_messages: defaultdict[int, MAVLinkMessageRecord]
    """Stores a mapping of each MAVLink message type received from the drone
    to the most recent copy of the message of that type. Some of these
    records may be cleared when we don't detect a heartbeat from the
    drone any more.
    """

    _last_drone_show_status_at: float | None = None
    """Monotonic timestamp of the latest drone-show status packet."""

    _mavftp_lock: Lock
    """Serializes MAVFTP connections whose cleanup resets all remote sessions."""

    _last_skybrush_status_info: DroneShowStatus | None = None

    _log_downloader: MAVLinkLogDownloader | None = None
    """Log downloader for the drone, constructed lazily.

    Use the `log_downloader` getter to access this property; this will
    ensure that the log downloader object is created on-demand.
    """

    _network_id: str = ""
    """Stores the MAVLink network ID of the drone (not part of the MAVLink
    messages; used by us to track which MAVLink network of ours the
    drone belongs to).
    """

    _system_id: int = 0
    """MAVLink system ID of the drone. Zero if unspecified or unknown."""

    _autopilot: Autopilot
    """Model of the autopilot used by this drone"""

    _battery: BatteryInfo
    """Battery status of the drone"""

    _configuring_data_streams: bool = False
    """Stores whether we are currently configuring the data stream rates for
    the drone. Used to avoid multiple parallel configuration attempts.
    """

    _first_connection: bool = True
    """Stores whether we are connecting to the drone for the first time;
    used to prevent a "probably rebooted warning" for the first connection.
    """

    _gps_fix: GPSFix
    """Current GPS fix status of the drone"""

    _last_autopilot_capabilities_requested_at: float | None = None

    _ekf_status_requested_at: float | None = None
    """When the server last asked the drone to stream EKF_STATUS_REPORT."""

    _ekf_position_rejected_reports: int = 0
    """Number of consecutive EKF_STATUS_REPORT messages whose position test
    ratio was over `EKF_POSITION_TEST_RATIO_LIMIT`."""

    _position_lost_landing: bool = False
    """Whether the drone reported in a STATUSTEXT, while armed, that it lands
    because it lost its position; cleared when it disarms."""
    """Stores the time when we attempted to retrieve the autopilot capabilities
    for the last time. Used to avoid frequent requests.
    """

    _last_data_stream_configuration_attempted_at: float | None = None
    """Stores the time when we attempted to configure the data streams for
    the last time. Used to avoid frequent reconfiguration attempts.
    """

    _last_skybrush_status_info: DroneShowStatus | None = None
    """The last firmware-specific status packet received from the UAV if it ever
    sent one.
    """

    _preflight_status: PreflightCheckInfo
    """The status of the preflight checks on the drone"""

    _position: GPSCoordinate
    """The current global position of the drone"""

    _rssi_mode: RSSIMode
    """Specifies how the RSSI values of the communication channels of the drone
    should be calculated.
    """

    _scheduled_takeoff_authorization_scope: AuthorizationScope = AuthorizationScope.NONE
    """The current authorization scope of the scheduled takeoff of the drone."""

    _scheduled_takeoff_time: int | None = None
    """Scheduled takeoff time of the drone, as a UNIX timestamp, in seconds"""

    _show_schedule_status: ShowScheduleStatus | None = None
    """The last show schedule echo of the drone, if its firmware counts the
    show start in cluster time."""

    _scheduled_takeoff_time_gps_time_of_week: int | None = None
    """Scheduled takeoff time of the drone, as a GPS time-of-week timestamp,
    in seconds"""

    _scheduled_takeoff_time_msec: int = 0
    """Millisecond part of the scheduled takeoff time of the drone"""

    _velocity: VelocityNED
    """Current velocity of the drone in NED coordinate system, m/sec"""

    def __init__(self, *args, **kwds):
        super().__init__(*args, **kwds)

        make_autopilot = self.driver.autopilot_factory or UnknownAutopilot
        self._autopilot = make_autopilot()

        self._battery = BatteryInfo()
        self._connected_event = Event()
        self._gps_fix = GPSFix()
        self._last_drone_show_status_at = None
        self._last_messages = defaultdict(MAVLinkMessageRecord)
        self._mavftp_lock = Lock()
        self._preflight_status = PreflightCheckInfo()
        self._position = GPSCoordinate()
        self._rssi_mode = RSSIMode.NONE
        self._velocity = VelocityNED()
        self._status_texts: deque[tuple[float, int, str]] = deque(
            maxlen=STATUS_TEXT_HISTORY
        )
        self._status_text_chunk: tuple[int, int] | None = None
        """ID and sequence number of the last STATUSTEXT chunk of a long text
        that may still continue (the chunk was full), or ``None``."""
        self._status_text_arrived = Event()

        self.notify_updated = None  # type: ignore
        self.send_log_message_to_gcs = nop

        self._reset_mavlink_version()

    @property
    def mavftp_lock(self) -> Lock:
        return self._mavftp_lock

    def assign_to_network_and_system_id(self, network_id: str, system_id: int) -> None:
        """Assigns the UAV to the MAVLink network with the given network ID.
        The UAV is assumed to have the given system ID in the given network, and
        it is assumed to have a component ID of 1 (primary autopilot). We are
        not talking to any other component of a MAVLink system yet.
        """
        if self._network_id:
            raise RuntimeError(
                f"This UAV is already a member of MAVLink network {self._network_id}"
            )
        elif not network_id:
            raise RuntimeError("MAVLink network ID may not be empty")

        self._network_id = network_id
        self._system_id = system_id

    async def arm(self, *, force: bool = False, channel: str = Channel.PRIMARY) -> None:
        """Arms the motors of the UAV.

        Args:
            force: whether to force the arming even if the UAV thinks it is not safe
        """
        return await self._set_armed_state(True, force=force, channel=channel)

    async def calibrate_accelerometer(self) -> ProgressEventsWithSuspension[None, str]:
        """Calibrates the accelerometers of the UAV.

        Yields:
            events describing the progress of the calibration

        Raises:
            NotSupportedError: if the accelerometer calibration is not supported
                on the UAV
        """
        try:
            async for event in self._autopilot.calibrate_accelerometer(self):
                yield event
        except NotImplementedError:
            # Turn NotImplementedError from the autopilot into a NotSupportedError
            raise NotSupportedError from None

    async def calibrate_compass(self) -> ProgressEventsWithSuspension[None, str]:
        """Calibrates the compasses of the UAV.

        Yields:
            events describing the progress of the calibration

        Raises:
            NotSupportedError: if the compass calibration is not supported on
                the UAV
        """
        try:
            async for event in self._autopilot.calibrate_compass(self):
                yield event
        except NotImplementedError:
            # Turn NotImplementedError from the autopilot into a NotSupportedError
            raise NotSupportedError from None

    async def calibrate_compass_motor_interference(
        self,
    ) -> ProgressEventsWithSuspension[None, str]:
        """Attempts to compensate for the interference between the compasses and the
        motors of the UAV.

        Yields:
            events describing the progress of the compensation procedure

        Raises:
            NotSupportedError: if the compensation is not supported on the UAV
        """
        try:
            async for event in self._autopilot.calibrate_compass_motor_interference(
                self
            ):
                yield event
        except NotImplementedError:
            # Turn NotImplementedError from the autopilot into a NotSupportedError
            raise NotSupportedError from None

    async def calibrate_component(
        self, component: str
    ) -> ProgressEventsWithSuspension[None, str]:
        """Calibrates a component of the UAV.

        Parameters:
            component: the component to calibrate; currently we support
                ``accel``, ``baro``, ``compass``, ``gyro``, ``level`` or
                ``compassmot`` (compass-motor interference).

        Raises:
            NotSupportedError: if the calibration of the given component is not
                supported on this UAV
            RuntimeError: if the UAV rejected to calibrate the component
        """
        if component == "accel":
            # Acceleration calibration takes a long time, needs user input and
            # involves progress handling so that's handled in a separate function
            async for event in self.calibrate_accelerometer():
                yield event
            return

        if component == "compass":
            # Compass calibration takes a long time and involves progress
            # handling so that's handled in a separate function
            async for event in self.calibrate_compass():
                yield event
            return

        if component == "compassmot":
            # Compass-motor interference calibration takes a long time and involves
            # progress handling so that's handled in a separate function
            async for event in self.calibrate_compass_motor_interference():
                yield event
            return

        # all other calibration procedures are handled with a single command
        params = [0] * 7
        if component == "baro":
            params[2] = 1
        elif component == "gyro":
            params[0] = 1
        elif component == "level":
            params[4] = 2
        else:
            raise NotSupportedError

        # In ArduCopter 4.5 (and maybe in other versions), the baro calibration
        # returns MAVResult.IN_PROGRESS if there is an airspeed sensor, which
        # we need to treat as a successful calibration.

        success = await self.driver.send_command_long(
            self,
            MAVCommand.PREFLIGHT_CALIBRATION,
            *params,
            allow_in_progress=(component == "baro"),
        )

        if not success:
            raise RuntimeError(f"Failed to calibrate component: {component!r}")

    def can_handle_firmware_update_target(self, target_id: str) -> bool:
        """Returns whether the UAV can handle uploads with the given target."""
        return self._autopilot.can_handle_firmware_update_target(target_id)

    async def clear_scheduled_takeoff_time(self) -> None:
        """Clears the scheduled takeoff time of the UAV."""
        await self.set_scheduled_takeoff_time(None)

    async def configure_geofence(
        self, configuration: GeofenceConfigurationRequest
    ) -> None:
        """Configures the geofence on the UAV."""
        return await self._autopilot.configure_geofence(self, configuration)

    async def configure_safety(self, configuration: SafetyConfigurationRequest) -> None:
        """Configures the safety features on the UAV."""
        return await self._autopilot.configure_safety(self, configuration)

    async def disarm(
        self,
        *,
        force: bool = False,
        channel: str = Channel.PRIMARY,
    ) -> None:
        """Disarms the motors of the UAV.

        Args:
            force: whether to force the arming even if the UAV thinks it is not safe
        """
        return await self._set_armed_state(False, force=force, channel=channel)

    def get_armed_state(self, now: float | None = None) -> bool | None:
        """Returns whether the autopilot reports itself armed in its last
        heartbeat (``MAV_MODE_FLAG_SAFETY_ARMED``), or ``None`` when that is
        not known: no heartbeat yet, the last one is older than
        `ARMED_HEARTBEAT_MAX_AGE`, or it says the flight controller cannot
        communicate (asleep, booting).

        Only the autopilot component's heartbeats reach the UAV. This is not
        ``DISARMED``, which tells whether the motor outputs are enabled (the
        hardware safety switch).
        """
        heartbeat = self.get_last_message(MAVMessageType.HEARTBEAT)
        if (
            heartbeat is None
            or self.get_age_of_message(MAVMessageType.HEARTBEAT, now)
            > ARMED_HEARTBEAT_MAX_AGE
            or not can_communicate_infer_from_heartbeat(heartbeat)
        ):
            return None
        return bool(heartbeat.base_mode & MAVModeFlag.SAFETY_ARMED.value)

    def get_age_of_message(self, type: int, now: float | None = None) -> float:
        """Returns the number of seconds elapsed since we have last seen a
        message of the given type.
        """
        record = self._last_messages.get(int(type))
        if now is None:
            now = monotonic()
        return now - record.timestamp if record else inf

    def get_age_of_drone_show_status(self, now: float | None = None) -> float:
        """Return the age of the latest drone-show status packet."""
        if now is None:
            now = monotonic()
        timestamp = self._last_drone_show_status_at
        return now - timestamp if timestamp is not None else inf

    def get_imu_temperatures(
        self, max_age: float = IMU_TEMPERATURE_MAX_AGE
    ) -> list[float | None]:
        """Returns the die temperature of each IMU of the UAV in degrees
        Celsius, IMU 0 first, from the SCALED_IMU messages it streams.

        An IMU without a reading in the last `max_age` seconds, or one that
        reports no temperature, is `None`. Trailing IMUs that never reported a
        temperature are left out, so a UAV with no reading at all yields an
        empty list, while one whose IMU 1 went silent yields `[t0, None]`.
        """
        now = monotonic()
        temperatures: list[float | None] = []
        reported = 0
        for index, type in enumerate(SCALED_IMU_TYPES):
            message = self.get_last_message(type)
            # MAVLink: 0 means "no temperature"; an IMU at 0 °C sends 1 (0.01 °C)
            if message is None or message.temperature == 0:
                temperatures.append(None)
                continue
            reported = index + 1
            fresh = self.get_age_of_message(type, now) <= max_age
            temperatures.append(message.temperature / 100 if fresh else None)
        return temperatures[:reported]

    async def get_geofence_status(self) -> GeofenceStatus:
        """Returns the status of the geofence of the UAV."""
        return await self._autopilot.get_geofence_status(self)

    def get_last_message(self, type: int) -> MAVLinkMessage | None:
        """Returns the last MAVLink message that was observed with the given
        type or `None` if we have not observed such a message yet.
        """
        record = self._last_messages.get(int(type))
        return record.message if record else None

    async def get_parameter(self, name: str, fetch: bool = False) -> float:
        """Returns the value of a parameter from the UAV.

        Raises:
            ParameterNotFoundError: if the drone replied with PARAM_ERROR that
                the parameter does not exist. Firmware that predates PARAM_ERROR
                does not reply at all, which looks like a lost packet.
            TooSlowError: if the drone did not reply in time
            AutopilotNotIdentifiedError: if no heartbeat arrived in time
        """
        await self._wait_for_autopilot_identification()
        response = await self._get_parameter(name)
        return self._autopilot.decode_param_from_wire_representation(
            response.param_value, response.param_type
        )

    async def _wait_for_autopilot_identification(self) -> None:
        """Waits a few heartbeat periods for the first heartbeat if we do not
        know the autopilot yet, because parameter values are encoded the way
        the autopilot expects them.

        Raises:
            AutopilotNotIdentifiedError: if no heartbeat arrived in time
        """
        if not isinstance(self._autopilot, UnknownAutopilot):
            return
        with move_on_after(AUTOPILOT_IDENTIFICATION_TIMEOUT):
            await self.wait_until_connected()
        if self._connection_state is not ConnectionState.CONNECTED:
            raise AutopilotNotIdentifiedError(self.id)

    async def _get_parameter(self, name: str) -> MAVLinkMessage:
        """Retrieves the value of a parameter from the UAV and returns a
        MAVLink message encapsulating the name, index, value and type of
        the parameter.
        """
        param_id = name.encode("utf-8")[:16]
        key, response = await self.driver.send_packet_with_retries(
            spec.param_request_read(param_id=param_id, param_index=-1),
            target=self,
            wait_for_one_of={
                "value": spec.param_value(param_id=param_id),
                "error": spec.param_error(param_id=param_id),
            },
            timeout=0.7,
        )
        if key == "error":
            if response.error == MAVParamError.DOES_NOT_EXIST:
                raise ParameterNotFoundError(name)
            raise MAVLinkExtensionError(
                f"Reading parameter {name} failed with PARAM_ERROR code "
                f"{response.error}"
            )
        return response

    async def get_version_info(self) -> VersionInfo:
        """Returns a dictionary mapping component names of this UAV to the
        corresponding version numbers.
        """
        while True:
            version_info = self.get_last_message(MAVMessageType.AUTOPILOT_VERSION)
            if version_info is not None:
                break

            success = await self._request_autopilot_capabilities()
            if not success:
                raise RuntimeError("Failed to request autopilot version number")

            # Do not send requests too often
            await sleep(0.5)

        result = {}

        for version in ("flight", "middleware", "os"):
            if getattr(version_info, f"{version}_sw_version", 0) > 0:
                result[f"{version}_sw"] = mavlink_version_number_to_semver(
                    getattr(version_info, f"{version}_sw_version", 0),
                    getattr(version_info, f"{version}_custom_version", None),
                )

        if version_info is not None and version_info.board_version > 0:
            result["board"] = mavlink_version_number_to_semver(
                version_info.board_version
            )

        return result

    async def flash_led(self, *, channel: str = Channel.PRIMARY) -> None:
        """Flashes the LED of the drone.

        Parameters:
            channel: the communication channel to send the command on
        """
        message = create_led_control_packet()
        await self.driver.send_packet(message, self, channel=channel)

    async def fly_to(self, target: GPSCoordinate) -> None:
        """Sends a command to the UAV to reposition it to the given coordinate,
        where the altitude may be specified in AMSL or AHL.
        """
        if self._autopilot.supports_repositioning:
            # Implementation of fly_to() with the MAVLink DO_REPOSITION command
            await self._fly_to_with_repositioning(target)
        else:
            # Implementation of fly_to() with a guided mode command
            await self._fly_to_in_guided_mode(target)

    async def _fly_to_in_guided_mode(self, target: GPSCoordinate) -> None:
        """Implementation of `fly_to()` using a MAVLink
        SET_POSITION_TARGET_GLOBAL_INT guided mode message.
        """
        type_mask = (
            PositionTargetTypemask.VX_IGNORE
            | PositionTargetTypemask.VY_IGNORE
            | PositionTargetTypemask.VZ_IGNORE
            | PositionTargetTypemask.AX_IGNORE
            | PositionTargetTypemask.AY_IGNORE
            | PositionTargetTypemask.AZ_IGNORE
            | PositionTargetTypemask.YAW_IGNORE
            | PositionTargetTypemask.YAW_RATE_IGNORE
        )

        if target.amsl is None:
            frame = MAVFrame.GLOBAL_RELATIVE_ALT_INT
            if target.ahl is None:
                # We cannot simply set Z_IGNORE in the type mask because that
                # does not work with ArduCopter (it would ignore the whole
                # position).
                altitude = self.status.position.ahl
            else:
                altitude = target.ahl
        else:
            frame = MAVFrame.GLOBAL_INT
            altitude = target.amsl

        lat, lon = int(target.lat * 1e7), int(target.lon * 1e7)

        message = spec.set_position_target_global_int(
            time_boot_ms=self.driver.get_time_boot_ms(),
            coordinate_frame=frame,
            type_mask=type_mask,
            # position
            lat_int=lat,
            lon_int=lon,
            alt=altitude,
            # velocity
            vx=0,
            vy=0,
            vz=0,
            # acceleration or force
            afx=0,
            afy=0,
            afz=0,
            # yaw
            yaw=0,
            yaw_rate=0,
        )

        # There is usually no confirmation for the guided mode command, unless
        # the drone streams us the POSITION_TARGET_GLOBAL_INT message, which it
        # does not necessarily do. So, we send the packet five times, with
        # 200 msec between attempts, and wait for a matching POSITION_TARGET_GLOBAL_INT
        # message, but we don't freak out if we don't get any response.
        response = spec.position_target_global_int(
            # position
            lat_int=lat,
            lon_int=lon,
            # note that we don't check the altitude in the response because the
            # position target feedback could come in AMSL or AHL
        )
        try:
            await self.driver.send_packet_with_retries(
                message, self, wait_for_response=response, timeout=0.2, retries=4
            )
        except TooSlowError:
            # Maybe it's okay anyway, see comment above
            pass

    async def _fly_to_with_repositioning(self, target: GPSCoordinate) -> None:
        """Implementation of `fly_to()` using a MAVLink DO_REPOSITION command
        with proper confirmation.
        """
        # PX4 supports AMSL only so we always convert to AMSL; NaN means to
        # hold the current altitude
        if target.amsl is not None:
            altitude = target.amsl
        else:
            altitude = (
                self.convert_ahl_to_amsl(target.ahl) if target.ahl is not None else nan
            )

        lat, lon = int(target.lat * 1e7), int(target.lon * 1e7)

        success = await self.driver.send_command_int(
            self,
            MAVCommand.DO_REPOSITION,
            frame=MAVFrame.GLOBAL_INT,
            param1=-1,  # speed (default)
            param2=0,  # flags
            param3=0,  # reserved
            param4=nan,  # yaw mode
            x=lat,  # latitude
            y=lon,  # longitude
            z=altitude,  # altitude
        )

        if not success:
            raise RuntimeError("Fly to waypoint command failed")

    @property
    def scheduled_takeoff_authorization_scope(self) -> AuthorizationScope:
        """Returns whether the UAV is authorized to do a scheduled takeoff and
        if so, what the scope of the authorization is.
        """
        return self._scheduled_takeoff_authorization_scope

    @property
    def scheduled_takeoff_time(self) -> int | None:
        """Returns the scheduled takeoff time of the UAV as a UNIX timestamp
        in seconds, truncated to an integer, or `None` if the UAV is not
        scheduled for an automatic takeoff.
        """
        return self._scheduled_takeoff_time

    @property
    def scheduled_takeoff_time_msec(self) -> int:
        """Returns the millisecond part (0-999) of the scheduled takeoff time
        of the UAV; zero if the UAV is not scheduled for an automatic takeoff.
        """
        return self._scheduled_takeoff_time_msec

    @property
    def show_schedule_status(self) -> ShowScheduleStatus | None:
        """The last show schedule echo of the UAV; ``None`` if its firmware
        does not count the show start in cluster time."""
        return self._show_schedule_status

    @property
    def scheduled_takeoff_time_gps_time_of_week(self) -> int | None:
        """Returns the scheduled takeoff time of the UAV as a GPS time of week
        value, or `None` if the UAV is not scheduled for an automatic takeoff.
        """
        return self._scheduled_takeoff_time_gps_time_of_week

    async def _set_parameter_single(self, name: str, value: float) -> float:
        """Sets the value of a single parameter on the UAV and returns the
        value the UAV confirmed.

        This function assumes that all sanity checks on the name and the value
        have already been performed by the caller.

        Raises:
            RuntimeError: if the UAV reports a value other than the one written
        """
        # We need to retrieve the current value of the parameter first because
        # we need its type
        param_id = name.encode("utf-8")[:16]
        response = await self._get_parameter(name)
        param_type = response.param_type
        encoded_value = self._autopilot.encode_param_to_wire_representation(
            value, param_type
        )
        _require_float32(name, encoded_value)

        try:
            # Only a PARAM_VALUE carrying the written value confirms the write:
            # a late reply to the read above carries the old value and must not
            # end the wait while the PARAM_SET itself was lost on the link.
            # ArduPilot sends no PARAM_VALUE at all when SERIALx_OPTIONS bit 10
            # is set for the primary telemetry channel (seen in 4.4), so a
            # timeout falls back to reading the parameter explicitly.
            confirmed = await self.driver.send_packet_with_retries(
                spec.param_set(
                    param_id=param_id,
                    param_value=encoded_value,
                    param_type=param_type,
                ),
                target=self,
                wait_for_response=(
                    "PARAM_VALUE",
                    _param_value_matcher(param_id, encoded_value),
                ),
                timeout=0.7,
            )
        except TooSlowError:
            confirmed = await self._get_parameter(name)

        observed_value = self._autopilot.decode_param_from_wire_representation(
            confirmed.param_value, confirmed.param_type
        )
        if not _same_wire_value(confirmed.param_value, encoded_value):
            raise RuntimeError(
                f"Failed to set parameter {name!r}, "
                f"tried to set {value!r}, got {observed_value!r}"
            )
        return observed_value

    async def set_parameter(self, name: str, value: float) -> float:
        """Sets the value of a single parameter on the UAV and returns the
        value the UAV confirmed.
        """
        _require_finite(name, value)
        await self._wait_for_autopilot_identification()
        return await self._set_parameter_single(name, value)

    async def set_parameters(self, parameters: dict[str, float]) -> None:
        """Sets the value of multiple parameters on the UAV, preferably in a
        more efficient manner if the autopilot of the drone supports MAVFTP
        parameter uploads.
        """
        if not parameters:
            return

        for name, value in parameters.items():
            _require_finite(name, value)

        await self._wait_for_autopilot_identification()
        if len(parameters) > 1 and self._autopilot.supports_mavftp_parameter_upload:
            # Do a bulk upload
            async with MAVFTP.use_for_uav(self) as ftp:
                filename, contents = self._autopilot.prepare_mavftp_parameter_upload(
                    parameters
                )
                # TODO(ntamas): handle error code when closing the file
                await ftp.put(contents, filename, skip_crc_check=True)

        else:
            # No support for bulk uploads, or we only have a single parameter,
            # so just do it one by one
            for name, value in sorted(parameters.items()):
                await self._set_parameter_single(name, value)

    async def test_component(
        self, component: str, *, channel: str = Channel.PRIMARY
    ) -> None:
        """Tests a component of the UAV.

        Parameters:
            component: the component to test; currently we support ``camera``,
                ``led``, ``motor`` and ``pyro``
            channel: the communication channel to use when sending the command
        """
        if component == "motor":
            # Older versions of ArduCopter did not support the motor count
            # parameter so let's just test all the motors one by one
            heartbeat = self.get_last_message(MAVMessageType.HEARTBEAT)
            motor_count = 4 if not heartbeat else MAVType(heartbeat.type).motor_count
            for i in range(motor_count):
                await self.driver.send_command_long(
                    self,
                    MAVCommand.DO_MOTOR_TEST,
                    i + 1,  # motor instance number
                    float(MotorTestThrottleType.PERCENT),
                    15,  # 15%
                    2,  # timeout: 2 seconds
                    0,  # 1 motor only
                    float(MotorTestOrder.DEFAULT),
                    channel=channel,
                )
                await sleep(3)

        elif component == "led":
            color_sequence = [
                Color(name)
                for name in "red lime blue yellow cyan magenta white".split()
            ]
            for index, color in enumerate(color_sequence):
                if index > 0:
                    await sleep(1)
                await self.set_led_color(color, channel=channel, duration=2)

        elif component == "pyro":
            await self.start_pyro_test()

        elif component == "camera":
            await self.trigger_camera_shutter()

        else:
            raise NotSupportedError

    async def handle_firmware_update(
        self, target_id: str, blob: bytes
    ) -> AsyncIterator[Progress]:
        async for event in self._autopilot.handle_firmware_update(
            self, target_id, blob
        ):
            yield event

        self.invalidate_version_info()

    def handle_message_autopilot_version(self, message: MAVLinkMessage):
        """Handles an incoming MAVLink AUTOPILOT_VERSION message targeted at
        this UAV.
        """
        self._autopilot = self._autopilot.refine_with_capabilities(message.capabilities)

        self._store_message(message)

        if self._mavlink_version < 2:
            if message.capabilities & MAVProtocolCapability.MAVLINK2:
                # Autopilot supports MAVLink 2 so switch to it
                self._mavlink_version = 2

                # The other side has to know that we have switched; we do it by
                # sending it a REQUEST_AUTOPILOT_CAPABILITIES message again
                self.driver.run_in_background(
                    self._request_autopilot_capabilities_and_ignore_result
                )
            else:
                # MAVLink 2 not supported by the drone. We do not support MAVLink 1
                # as most of the messages we use are MAVLink 2 only, so indicate
                # a protocol error at this point and bail out.
                self.ensure_error(FlockwaveErrorCode.AUTOPILOT_PROTOCOL_ERROR)

    def handle_message_battery_status(self, message: MAVLinkMessage):
        """Handles an incoming MAVLink BATTERY_STATUS message targeted at this
        UAV.
        """
        calib = self._compass_motor_interference_calibration
        if calib is not None:
            calib.handle_message_battery_status(message)

    def handle_message_command_long(self, message: MAVLinkMessage):
        if message.command == MAVCommand.ACCELCAL_VEHICLE_POS:
            self.accelerometer_calibration.handle_message_accelcal_vehicle_pos(message)
        else:
            # Do not raise an exception here, otherwise it would be an easy way
            # to crash the extension -- just send an unsupported COMMAND_LONG
            pass

    def handle_message_drone_show_status(self, message: MAVLinkMessage):
        """Handles an incoming drone show specific status message targeted at
        this UAV.
        """
        data = DroneShowStatus.from_mavlink_message(message)

        self._last_skybrush_status_info = data

        # Process the basic part of the packet that is always present (both with
        # the standard and the compact telemetry profile)
        self._update_gps_fix_type_and_satellite_count(data.gps_fix, data.num_satellites)

        gps_start_time = data.start_time if data.start_time >= 0 else None
        if self._show_schedule_status is None:
            self._scheduled_takeoff_time_msec = (
                data.start_time_msec if gps_start_time is not None else 0
            )
        if (
            self._show_schedule_status is None
            and gps_start_time != self._scheduled_takeoff_time_gps_time_of_week
        ):
            self._scheduled_takeoff_time_gps_time_of_week = gps_start_time
            if gps_start_time is None:
                self._scheduled_takeoff_time = None
            else:
                self._scheduled_takeoff_time = int(
                    nearest_week(
                        gps_time_of_week_to_utc(gps_start_time).timestamp(), time()
                    )
                )

        self._scheduled_takeoff_authorization_scope = data.authorization_scope
        self._last_drone_show_status_at = monotonic()

        debug = data.message.encode("utf-8")

        self._update_errors_from_drone_show_status_packet(data)

        updates: dict[str, Any] = {
            "light": data.light,
            "gps": self._gps_fix,
            "debug": debug,
        }

        if self._rssi_mode is RSSIMode.RTCM_COUNTERS:
            updates["rssi"] = [
                rtcm_counter_to_rssi(data.rtcm_counters[0]),
                rtcm_counter_to_rssi(data.rtcm_counters[1]),
            ]

        # If the status packet has an extended section, process the extended part
        if data.extension:
            extended_part = data.extension

            # Process the missing information that the standard telemetry
            # provides with the GLOBAL_POSITION_INT packet
            self._position.lat = extended_part.lat
            self._position.lon = extended_part.lng
            self._position.amsl = extended_part.alt
            self._position.ahl = extended_part.relative_alt
            self._velocity.x = extended_part.vx
            self._velocity.y = extended_part.vy
            self._velocity.z = extended_part.vz

            # Process the missing information that the standard telemetry
            # provides with the GPS_RAW_INT packet
            self._gps_fix.horizontal_accuracy = extended_part.h_acc
            self._gps_fix.vertical_accuracy = extended_part.v_acc

            updates["position"] = self._position
            updates["velocity"] = self._velocity
            updates["heading"] = extended_part.heading

        self.update_status(**updates)

        self.notify_updated()

    def handle_message_show_schedule_status(self, message: MAVLinkMessage) -> None:
        """Handles an incoming show schedule echo of this UAV. The start that
        the UAV reports comes from the echo from then on."""
        echo = ShowScheduleStatus.from_mavlink_message(message, time())
        if echo is None:
            return
        self._show_schedule_status = echo
        start = (
            self.driver.show_schedule.wall_at(echo.start_cluster_us)
            if echo.has_start
            else None
        )
        if start is None:
            self._scheduled_takeoff_time = None
            self._scheduled_takeoff_time_msec = 0
        else:
            seconds, msec = split_start_time(start)
            self._scheduled_takeoff_time = seconds
            self._scheduled_takeoff_time_msec = msec

    def handle_message_heartbeat(self, message: MAVLinkMessage):
        """Handles an incoming MAVLink HEARTBEAT message targeted at this UAV."""
        if self._mavlink_version < 2 and message.get_msgbuf()[0] == 253:
            # Other side sent a MAVLink 2 heartbeat so we can switch to MAVLink
            # 2 as well
            self._mavlink_version = 2

        # Get the age of the _last_ heartbeat, will be used later
        age_of_last_heartbeat = self.get_age_of_message(MAVMessageType.HEARTBEAT)

        # Store a copy of the heartbeat
        self._store_message(message)

        # Determine whether the heartbeat indicates that it makes sense trying
        # to initiate communication with the UAV. Heartbeats that indicate that
        # the UAV is powering down or is completely powered down will not trigger
        # further communication with the UAV.
        can_communicate = can_communicate_infer_from_heartbeat(message)

        # If the heartbeat indicates that we might not be able to communicate
        # with the drone yet (maybe the heartbeat is sent by the wifi module on
        # behalf of the drone while the FC is off), let's not initiate
        # communication but just keep track of whatever we've found in the
        # heartbeat
        if not can_communicate:
            self._update_errors_from_inactive_state()
            self.update_status(mode="off", gps=OurGPSFixType.NO_FIX)
            self.notify_updated()
            return

        if self._connection_state is not ConnectionState.CONNECTED:
            self.notify_reconnection(message)

        # Do we already have basic information about the autopilot capabilities?
        # If we don't, ask for them.
        if not self.driver.autopilot_factory and not self.get_last_message(
            MAVMessageType.AUTOPILOT_VERSION
        ):
            now = monotonic()
            if (
                self._last_autopilot_capabilities_requested_at is None
                or now - self._last_autopilot_capabilities_requested_at > 2
            ):
                self._last_autopilot_capabilities_requested_at = now
                self.driver.run_in_background(
                    self._request_autopilot_capabilities_and_ignore_result
                )

        # If we haven't received a SYS_STATUS message for a while but we keep
        # on receiving heartbeats, chances are that the data streams are not
        # configured correctly so we configure them.
        #
        # TODO(ntamas): This can be problematic with Skynet if it is deduplicating
        # HEARTBEAT or SYS_STATUS messages that contain no change. Make sure that
        # in these cases self.driver.assume_data_streams_configured is True
        if (
            not self.driver.assume_data_streams_configured
            and age_of_last_heartbeat < 2
            and self.get_age_of_message(MAVMessageType.SYS_STATUS) > 5
        ):
            self._configure_data_streams_soon()

        self._request_ekf_status_reports_if_needed()

        # Update error codes and basic status info if needed
        if self._autopilot.is_duplicate_message(message):
            self.touch_status()
        else:
            self._update_errors_from_sys_status_and_heartbeat()
            self.update_status(
                mode=self._autopilot.describe_mode(
                    message.base_mode, message.custom_mode, message.type
                )
            )

        self.notify_updated()

    def handle_message_global_position_int(self, message: MAVLinkMessage):
        # TODO(ntamas): reboot detection with time_boot_ms

        if abs(message.lat) <= 900000000:
            self._position.lat = message.lat / 1e7
            self._position.lon = message.lon / 1e7
            self._position.amsl = message.alt / 1e3
            self._position.ahl = message.relative_alt / 1e3
        else:
            # Some drones, such as the Parrot Bebop 2, use 2^31-1 as latitude
            # and longitude to indicate that no GPS fix has been obtained yet,
            # so treat any values outside the valid latitude range as invalid
            self._position.lat = self._position.lon = self._position.amsl = (
                self._position.ahl
            ) = 0

        self._velocity.x = message.vx / 100
        self._velocity.y = message.vy / 100
        self._velocity.z = message.vz / 100

        if abs(message.hdg) <= 36000:
            heading = message.hdg / 100
        else:
            heading = 0

        self.update_status(
            position=self._position, velocity=self._velocity, heading=heading
        )
        self.notify_updated()

    def handle_message_ekf_status_report(self, message: MAVLinkMessage):
        """Handles an incoming ArduPilot EKF_STATUS_REPORT message targeted at
        this UAV.
        """
        self._store_message(message)
        if message.pos_horiz_variance > EKF_POSITION_TEST_RATIO_LIMIT:
            self._ekf_position_rejected_reports += 1
        else:
            self._ekf_position_rejected_reports = 0
        self._update_errors_from_sys_status_and_heartbeat()
        self.touch_status()
        self.notify_updated()

    def _is_position_lost(self, heartbeat: MAVLinkMessage) -> bool:
        """Returns whether an armed drone has lost its position estimate: it
        reported a position-loss landing, or its last EKF_STATUS_REPORT has no
        absolute position, is in constant-position mode, or the EKF has been
        rejecting the position fixes.
        """
        if not heartbeat.base_mode & MAVModeFlag.SAFETY_ARMED:
            self._position_lost_landing = False
            return False
        if self._position_lost_landing:
            return True

        record = self._last_messages.get(MAVMessageType.EKF_STATUS_REPORT)
        if record is None or record.age > EKF_STATUS_REPORT_MAX_AGE:
            return False
        flags = record.message.flags
        return (
            not flags & EKFStatusFlags.POS_HORIZ_ABS
            or not flags & EKFStatusFlags.POS_VERT_ABS
            or bool(flags & EKFStatusFlags.CONST_POS_MODE)
            or self._ekf_position_rejected_reports >= EKF_POSITION_REJECTED_REPORTS
        )

    def _request_ekf_status_reports_if_needed(self) -> None:
        """Asks an ArduPilot drone to stream EKF_STATUS_REPORT if it has not
        sent one recently; the drone show firmware does not stream it on its
        own. Asks at most every ten seconds.
        """
        if self.driver.assume_data_streams_configured or not isinstance(
            self._autopilot, ArduPilot
        ):
            return
        if self.get_age_of_message(MAVMessageType.EKF_STATUS_REPORT) <= 5:
            return
        now = monotonic()
        if (
            self._ekf_status_requested_at is not None
            and now - self._ekf_status_requested_at < 10
        ):
            return
        self._ekf_status_requested_at = now
        self.driver.run_in_background(self._request_ekf_status_reports)

    async def _request_ekf_status_reports(self) -> None:
        try:
            await self.driver.send_command_long(
                self,
                MAVCommand.SET_MESSAGE_INTERVAL,
                param1=MAVMessageType.EKF_STATUS_REPORT,
                param2=EKF_STATUS_REPORT_INTERVAL * 1000000,
                timeout=1,
                retries=1,
            )
        except (TooSlowError, NotSupportedError):
            self.driver.log.warning(
                "Failed to ask for EKF status reports",
                extra={"id": log_id_for_uav(self)},
            )

    def handle_message_extended_sys_state(self, message: MAVLinkMessage):
        """Stores the autopilot's landed state for safety-sensitive operations."""
        self._store_message(message)

    def handle_message_gps_raw_int(self, message: MAVLinkMessage):
        num_sats = message.satellites_visible

        self._gps_fix.horizontal_accuracy = (
            message.h_acc / 1000.0 if message.h_acc > 0 else None
        )
        self._gps_fix.vertical_accuracy = (
            message.v_acc / 1000.0 if message.v_acc > 0 else None
        )
        self._update_gps_fix_type_and_satellite_count(
            GPSFixType(message.fix_type).to_ours(), num_sats if num_sats < 255 else None
        )

        self.update_status(gps=self._gps_fix)
        self.notify_updated()

    def handle_message_log_data(self, message: MAVLinkMessage):
        self.log_downloader.handle_message_log_data(message)

    def handle_message_log_entry(self, message: MAVLinkMessage):
        self.log_downloader.handle_message_log_entry(message)

    def handle_message_mag_cal_progress(self, message: MAVLinkMessage):
        self.compass_calibration.handle_message_mag_cal_progress(message)

    def handle_message_mag_cal_report(self, message: MAVLinkMessage):
        self.compass_calibration.handle_message_mag_cal_report(message)

    def handle_message_radio_status(self, message: MAVLinkMessage):
        if self._rssi_mode is not RSSIMode.RADIO_STATUS:
            return

        # Limitations:
        # - Currently we do not account for multiple connections; we always
        #   update the RSSI of the first connection. This is fine for the time
        #   being because we assume that the wifi connection (which provides
        #   the RSSI value) is the first connection, and the radio connection is
        #   not supposed to be bi-directional.
        # - We handle the conventions of the MAVESP8266 firmware only.
        #   MAVESP8266 simply uses WiFi.RSSI(), which is a 8-bit signed int
        #   representing the signal level in dBm. We scale the value to a
        #   0% - 100% range such that anything less than -100 dBm is 0% and
        #   anything larger than -50 dBm is 100%.
        # - In AP mode, the MAVESP8266 firmware transmits 0 as the RSSI value,
        #   which is interpreted as 0 dBm here and translated to 200%, which then
        #   gets clamped to 100%.

        # Unsigned-to-signed conversion to work around MAVLink data type issues
        rssi_dbm = message.rssi if message.rssi <= 127 else message.rssi - 256
        rssi = min(max(0, int((rssi_dbm + 100) * 2)), 100)
        self.update_rssi(index=0, value=rssi)

    def handle_message_scaled_imu(self, message: MAVLinkMessage):
        """Handles an incoming MAVLink SCALED_IMU, SCALED_IMU2 or SCALED_IMU3
        message targeted at this UAV."""
        self._store_message(message)
        calib = self._compass_motor_interference_calibration
        if calib is not None:
            calib.handle_message_scaled_imu(message)

    def handle_message_sys_status(self, message: MAVLinkMessage):
        self._store_message(message)

        if self._autopilot.is_duplicate_message(message):
            self.touch_status()
        else:
            self._update_errors_from_sys_status_and_heartbeat()

            # Update battery status
            if message.voltage_battery < 65535:
                self._battery.voltage = message.voltage_battery / 1000
            else:
                self._battery.voltage = 0.0
            if message.battery_remaining == -1:
                self._battery.percentage = None
            elif self._autopilot.is_battery_percentage_reliable:
                self._battery.percentage = message.battery_remaining
            else:
                self._battery.percentage = None

            self.update_status(battery=self._battery)

        self.notify_updated()

    def handle_message_system_time(self, message: MAVLinkMessage):
        """Handles an incoming MAVLink SYSTEM_TIME message targeted at this UAV."""
        previous_message = self._get_previous_copy_of_message(message)
        if previous_message:
            # TODO(ntamas): compare the time since boot with the previous
            # version to detect reboot events
            pass

        self._store_message(message)

    @property
    def accelerometer_calibration(self) -> AccelerometerCalibration:
        """State object of the accelerometer calibration procedure."""
        if self._accelerometer_calibration is None:
            self._accelerometer_calibration = AccelerometerCalibration()
        return self._accelerometer_calibration

    @property
    def compass_calibration(self) -> CompassCalibration:
        """State object of the compass calibration procedure."""
        if self._compass_calibration is None:
            self._compass_calibration = CompassCalibration()
        return self._compass_calibration

    @property
    def compass_motor_interference_calibration(
        self,
    ) -> CompassMotorInterferenceCalibration:
        """State object of the compass-motor interference calibration procedure."""
        if self._compass_motor_interference_calibration is None:
            self._compass_motor_interference_calibration = (
                CompassMotorInterferenceCalibration()
            )
        return self._compass_motor_interference_calibration

    @property
    def is_connected(self) -> bool:
        """Returns whether the UAV is connected to the ground station and we
        have seen heartbeats from it recently (even if they indicated that the
        drone is in a sleep state).
        """
        return self._connection_state is not ConnectionState.DISCONNECTED

    @property
    def log_downloader(self) -> MAVLinkLogDownloader:
        """State object of the log download procedure."""
        if self._log_downloader is None:
            self._log_downloader = MAVLinkLogDownloader.for_uav(self)
        return self._log_downloader

    @property
    def mavlink_version(self) -> int:
        """The MAVLink version supported by this UAV."""
        return self._mavlink_version

    @property
    def network_id(self) -> str:
        """The network ID of the UAV."""
        return self._network_id

    @property
    def system_id(self) -> int:
        """The system ID of the UAV."""
        return self._system_id

    def notify_disconnection(self) -> None:
        """Notifies the UAV state object that we have detected that it has been
        disconnected from the network. In other words, the heartbeats from the
        drone have ceased arriving.
        """
        self._set_connection_state(ConnectionState.DISCONNECTED, None)

    def _notify_rebooted_by_us(self) -> None:
        """Notifies the UAV state object that we have rebooted the UAV ourselves
        and we should configure its data streams again soon once we re-establish
        connection.
        """
        self.driver.run_in_background(
            delayed(1, self.notify_disconnection, ensure_async=True)  # type: ignore[reportArgumentType]
        )

    def _reset_mavlink_version(self) -> None:
        """Resets the MAVLink protocol version used by messages sent to this
        UAV to the default value.

        Currently we assume that all the drones we are trying to talk to
        support MAVLink 2, so we always reset to MAVLink 2.
        """
        self._mavlink_version = 2

    def notify_status_text(
        self, text: str, severity: int, *, chunk_id: int = 0, chunk_seq: int = 0
    ) -> None:
        """Notifies the UAV state object that the drone sent a STATUSTEXT
        message. Recent ones explain refused commands; a position-loss landing
        raises the position error until the drone disarms.

        ArduPilot sends a text longer than 50 characters as several messages
        sharing a non-zero ``chunk_id``, numbered by ``chunk_seq``; the chunks
        are joined into one text here.
        """
        previous = self._status_text_chunk
        previous_text = ""
        if (
            chunk_id
            and chunk_seq > 0
            and previous == (chunk_id, chunk_seq - 1)
            and self._status_texts
        ):
            _, severity, previous_text = self._status_texts.pop()
            text = previous_text + text
        self._status_text_chunk = (
            (chunk_id, chunk_seq)
            if chunk_id and len(text) - len(previous_text) >= STATUS_TEXT_CHUNK_LENGTH
            else None
        )
        self._status_texts.append((monotonic(), severity, text))
        event, self._status_text_arrived = self._status_text_arrived, Event()
        event.set()

        if text.lower().startswith(POSITION_LOST_LANDING_TEXTS) and (
            self.get_armed_state() is True
        ):
            self._position_lost_landing = True

    def _last_warning_text_since(self, since: float) -> str | None:
        """Returns the last STATUSTEXT of warning severity or worse that the
        drone sent at or after the given monotonic time.
        """
        for received_at, severity, text in reversed(self._status_texts):
            if received_at < since:
                break
            if severity <= MAVSeverity.WARNING:
                return text
        return None

    async def explain_refusal(self, error: Exception, *, since: float) -> NoReturn:
        """Raises the given error, with the reason the drone gave for it in a
        STATUSTEXT sent since the given monotonic time, if there is one.

        Waits at most `REFUSAL_REASON_WAIT` seconds for that STATUSTEXT, as
        ArduPilot may send it after the acknowledgment.
        """
        reason = self._last_warning_text_since(since)
        if reason is None:
            with move_on_after(REFUSAL_REASON_WAIT):
                while reason is None:
                    await self._status_text_arrived.wait()
                    reason = self._last_warning_text_since(since)

        # The reason may be the first chunk of a longer text: wait for the rest
        with move_on_after(STATUS_TEXT_CHUNK_WAIT):
            while reason is not None and self._status_text_chunk is not None:
                await self._status_text_arrived.wait()
                reason = self._last_warning_text_since(since)

        if reason:
            raise error.__class__(f"{error} ({reason})") from None
        raise error

    def can_confirm_flight_mode(self) -> bool:
        """Returns whether the flight mode a command selects can be confirmed
        from the heartbeats of the drone: it runs ArduPilot, whose mode
        numbers the server knows, and it is armed. A drone on the ground may
        leave the mode by itself (the show firmware returns to its show mode).
        """
        return isinstance(self._autopilot, ArduPilot) and self.get_armed_state() is True

    async def confirm_flight_mode(
        self, mode: str, *, since: float, description: str
    ) -> None:
        """Waits until a heartbeat of the drone shows the given flight mode.

        Args:
            mode: the name of the flight mode that the command selects
            since: the monotonic time the command was sent; older heartbeats
                do not count
            description: what the command does, for messages

        Raises:
            RuntimeError: if a heartbeat received at least
                `FLIGHT_MODE_CONFIRMATION_SETTLE` seconds after the wait
                started still shows another mode after
                `FLIGHT_MODE_CONFIRMATION_TIMEOUT` seconds, naming that mode
                and the reason the drone gave in a STATUSTEXT, if any
        """
        _, expected, _ = self._autopilot.get_flight_mode_numbers(mode)
        started = monotonic()
        while True:
            now = monotonic()
            record = self._last_messages.get(MAVMessageType.HEARTBEAT)
            if (
                record is not None
                and (heartbeat := record.message) is not None
                and record.timestamp > since
            ):
                if (
                    heartbeat.base_mode & MAVModeFlag.CUSTOM_MODE_ENABLED
                    and heartbeat.custom_mode == expected
                ):
                    return
                if (
                    now - started >= FLIGHT_MODE_CONFIRMATION_TIMEOUT
                    and record.timestamp - started >= FLIGHT_MODE_CONFIRMATION_SETTLE
                ):
                    actual = self._autopilot.describe_mode(
                        heartbeat.base_mode, heartbeat.custom_mode, heartbeat.type
                    )
                    await self.explain_refusal(
                        RuntimeError(
                            f"{description} sent, but the drone is in "
                            f"{actual.upper()}, not {mode.upper()}"
                        ),
                        since=since,
                    )
            if now - started >= FLIGHT_MODE_CONFIRMATION_GIVE_UP:
                self.driver.log.warning(
                    f"{description}: no heartbeat to confirm the {mode} mode",
                    extra={"id": log_id_for_uav(self)},
                )
                return
            await sleep(0.05)

    def notify_prearm_failure(self, message: str) -> None:
        """Notifies the UAV state object that a prearm check has failed."""
        self._preflight_status.message = message
        self._preflight_status.result = PreflightCheckResult.FAILURE

    def notify_reconnection(self, heartbeat: MAVLinkMessage) -> None:
        """Notifies the UAV state object that it has been reconnected to the
        network.
        """
        if can_communicate_infer_from_heartbeat(heartbeat):
            new_state = ConnectionState.CONNECTED
            if not self.driver.assume_data_streams_configured:
                self._configure_data_streams_soon(force=True)
        else:
            new_state = ConnectionState.SLEEPING
        self._set_connection_state(new_state, heartbeat)

    @property
    def preflight_status(self) -> PreflightCheckInfo:
        return self._preflight_status

    async def reboot(self, channel: str = Channel.PRIMARY) -> None:
        """Reboots the autopilot of the UAV."""
        success = await self.driver.send_command_long(
            self,
            MAVCommand.PREFLIGHT_REBOOT_SHUTDOWN,
            1,  # reboot autopilot
            channel=channel,
        )
        if not success:
            raise RuntimeError("Reset command failed")
        else:
            self._notify_rebooted_by_us()

    async def reboot_after_update(
        self,
        channel: str = Channel.PRIMARY,
        *,
        timeout: float | None = None,
        retries: int | None = None,
    ) -> None:
        """Reboots the autopilot of the UAV and keeps it in the bootloader
        until upgraded.

        This function should be called after an over-the-air update if the UAV
        supports over-the-air updates.

        Parameters:
            channel: the channel to send the command on
            timeout: time to wait for each acknowledgment; `None` means to use
                the default timeout of the driver
            retries: maximum number of retries; `None` means to use the default
                retry count of the driver
        """
        success = await self.driver.send_command_long(
            self,
            MAVCommand.PREFLIGHT_REBOOT_SHUTDOWN,
            3,  # reboot autopilot and stay in bootloader until updated
            channel=channel,
            timeout=timeout,
            retries=retries,
        )
        if not success:
            raise RuntimeError("Reset and update command failed")
        else:
            self._notify_rebooted_by_us()

    async def reload_show(self) -> None:
        """Asks the UAV to reload the current drone show file."""
        # param1 = 0 if we want to reload the show file
        success = await self.driver.send_command_long(
            self, MAVCommand.USER_1, SkybrushUserCommand.RELOAD_SHOW
        )
        if not success:
            raise RuntimeError("Failed to reload show file")

    async def remove_show(self) -> None:
        """Asks the UAV to remove the current drone show file."""
        # param1 = 1 if we want to clear the show file
        success = await self.driver.send_command_long(
            self, MAVCommand.USER_1, SkybrushUserCommand.REMOVE_SHOW
        )
        if not success:
            raise RuntimeError("Failed to remove show file")

    async def hold_position(self, *, channel: str = Channel.PRIMARY) -> None:
        """Stops the UAV and makes it keep its place: ArduPilot's GUIDED mode,
        entered without a target.

        Raises:
            NotSupportedError: if the UAV does not run ArduPilot; GUIDED means
                offboard control on PX4
        """
        if not isinstance(self._autopilot, ArduPilot):
            raise NotSupportedError("Hold position is supported on ArduPilot only")

        # ArduPilot ignores a request for the mode it is already in, so a drone
        # flying to a target in GUIDED has to leave the mode to drop the target
        if self.is_in_flight_mode("guided"):
            await self.set_mode("brake", channel=channel)
        await self.set_mode("guided", channel=channel)

    def is_in_flight_mode(self, mode: str) -> bool:
        """Returns whether the last heartbeat of the UAV shows the given
        ArduPilot flight mode.
        """
        heartbeat = self.get_last_message(MAVMessageType.HEARTBEAT)
        if heartbeat is None or not isinstance(self._autopilot, ArduPilot):
            return False
        _, number, _ = self._autopilot.get_flight_mode_numbers(mode)
        return bool(
            heartbeat.base_mode & MAVModeFlag.CUSTOM_MODE_ENABLED
            and heartbeat.custom_mode == number
        )

    async def set_mode(
        self, mode: int | str, *, channel: str = Channel.PRIMARY
    ) -> None:
        """Attempts to set the UAV in the given custom mode."""
        if isinstance(mode, str):
            try:
                mode = int(mode)
            except ValueError:
                pass

        if isinstance(mode, int):
            base_mode, submode = MAVModeFlag.CUSTOM_MODE_ENABLED, 0
        elif isinstance(mode, str):
            try:
                base_mode, mode, submode = self._autopilot.get_flight_mode_numbers(mode)
            except NotSupportedError:
                raise ValueError(
                    "setting flight modes by name is not supported"
                ) from None
        else:
            raise TypeError("flight mode must be numeric or string")

        success = await self.driver.send_command_long(
            self,
            MAVCommand.DO_SET_MODE,
            param1=float(base_mode),
            param2=float(mode),
            param3=float(submode),
            channel=channel,
        )

        if not success:
            raise RuntimeError(f"UAV rejected flight mode {mode}")

    async def set_servo(
        self, servo: int, value: int, *, channel: str = Channel.PRIMARY
    ) -> None:
        """Asks the UAV to set one of its servo channels to a given value.

        Args:
            servo: the index of the servo channel (1-based)
            value: the PWM value to set on the servo channel, in microseconds
        """
        if servo < 1:
            raise RuntimeError("Invalid servo channel index")
        if value < 0:
            raise RuntimeError("Invalid servo channel value")

        success = await self.driver.send_command_long(
            self,
            MAVCommand.DO_SET_SERVO,
            param1=float(servo),
            param2=float(value),
            channel=channel,
        )

        if not success:
            raise RuntimeError(f"UAV rejected setting servo channel {servo} to {value}")

    @property
    def supports_scheduled_takeoff(self) -> bool:
        """Returns whether the UAV supports scheduled takeoffs."""
        return self._autopilot.supports_scheduled_takeoff

    async def set_authorization_scope(self, scope: AuthorizationScope) -> None:
        """Sets or clears whether the UAV has authorization to perform an
        automatic takeoff.
        """
        await self.set_parameter("SHOW_START_AUTH", authorization_scope_to_int(scope))

    async def set_scheduled_takeoff_time(
        self, seconds: int | None, msec: int = 0
    ) -> None:
        """Sets the scheduled takeoff time of the UAV to the given timestamp in
        whole seconds plus a millisecond part (0-999). Setting the takeoff time
        to `None` or a negative number will clear the takeoff time.
        """
        # The UAV needs GPS time of week so we convert it first. Note that we
        # convert the UNIX timestamp to a datetime first because UNIX timestamps
        # do not have leap seconds (every day is 86400 seconds in UNIX time) so
        # they are inherently ambiguous

        if seconds is None or seconds < 0:
            gps_time_of_week = -1
        else:
            dt = datetime.fromtimestamp(int(seconds), tz=timezone.utc)
            _, gps_time_of_week = datetime_to_gps_time_of_week(dt)

        # The firmware reads SHOW_START_MSEC with SHOW_START_TIME, so it is
        # written with every start: a value left over from an earlier start
        # would move this one. Firmware without it still gets whole seconds.
        if gps_time_of_week >= 0:
            try:
                await self.set_parameter("SHOW_START_MSEC", msec)
            except Exception as ex:
                self.driver.log.warning(
                    f"Could not set SHOW_START_MSEC: {ex}", extra={"id": self.id}
                )
        await self.set_parameter("SHOW_START_TIME", gps_time_of_week)

    async def set_led_color(
        self,
        color: Color | None,
        *,
        channel: str = Channel.PRIMARY,
        duration: float = 5,
    ) -> None:
        """Sets the color of the drone LED to a specific RGB color."""
        if color is not None:
            red, green, blue = color_to_rgb8_triplet(color)
            duration_msec = max(0, min(int(duration * 1000), 65535))
            effect = 1
        else:
            red, green, blue = 0, 0, 0
            duration_msec = 0
            effect = 0

        message = create_led_control_packet(
            [
                red,
                green,
                blue,
                duration_msec & 0xFF,
                duration_msec >> 8,
                effect,
            ]
        )
        await self.driver.send_packet(message, self, channel=channel)

    async def start_pyro_test(
        self, channel: int | tuple[int, int] | None = None, delay: float = 2
    ) -> None:
        """Asks the UAV to start testing its pyro channels.

        Args:
            channel: the channel index to test or the channels to test. ``None``
                means to test all channels.
            delay: time between tests of consecutive channels, in seconds
        """
        if channel is None:
            start, end = 0, 256
        elif isinstance(channel, int):
            start, end = channel, channel + 1
        else:
            start, end = channel

        num_channels = end - start
        if num_channels <= 0:
            return

        success = await self.driver.send_command_long(
            self,
            MAVCommand.USER_1,
            SkybrushUserCommand.TEST_PYRO,
            start,
            num_channels,
            delay,
        )
        if not success:
            raise RuntimeError("Failed to start pyro test")

    async def takeoff_to_relative_altitude(
        self, altitude: float = 2.5, *, channel: str = Channel.PRIMARY
    ) -> None:
        """Instructs the UAV to take off to a relative altitude above its
        current position.

        Parameters:
            altitude: the relative altitude above the current position of the
                UAV where we should take off to
            channel: the channel to use to send the command

        Raises:
            RuntimeError: if the command cannot be sent to the UAV or if it does
                not acknowledge the takeoff command
        """
        # Okay, so the NAV_TAKEOFF command sucks big time. ArduCopter interprets
        # the last argument as relative altitude above the ground, which totally
        # makes sense. PX4 interprets it as _absolute_ AMSL instead, and treats
        # NaN as "just pick a sensible takeoff altitude". Furthermore, ArduCopter
        # ignores the latitude and longitude while PX4 insists them to be NaN
        # (otherwise they are treated as coordinates to take off to). This stems
        # from the fact that MAV reference frames are not supported in PX4:
        #
        # https://github.com/PX4/PX4-Autopilot/issues/10246
        #
        # The lowest common denominator is to send NaN as the latitude and
        # longitude, and make the takeoff altitude dependent on whether the
        # autopilot supports the local reference frame. However, the ArduCopter
        # SITL simulator blows up when we do so -- so for ArduCopter, we send
        # zeros instead.
        if not self._autopilot.supports_local_frame:
            try:
                # We assume that we are at zero meters AHL
                altitude = self.convert_ahl_to_amsl(altitude, current_ahl=0)
            except RuntimeError:
                # No position yet, just send NaN and hope for the best
                altitude = nan

        # set takeoff coordinate. PX4 needs NaN / NaN, ArduPilot needs 0 / 0
        lat, lon = nan, nan
        if isinstance(self._autopilot, ArduPilot):
            lat, lon = 0, 0

        if not await self.driver.send_command_long(
            self,
            MAVCommand.NAV_TAKEOFF,
            param4=nan,  # yaw should stay the same
            param5=lat,  # latitude
            param6=lon,  # longitude
            param7=altitude,  # takeoff altitude
            channel=channel,
        ):
            raise RuntimeError("Failed to send takeoff command")

    @asynccontextmanager
    async def temporarily_arm(
        self, *, force: bool = False, channel: str = Channel.PRIMARY
    ) -> AsyncIterator[None]:
        """Temporarily arms the UAV while the execution is in the context, disarming it
        upon exiting the context. Disarming is done at a best-effort basis; failures
        will be ignored.
        """
        try:
            await self.arm(force=force, channel=channel)
            yield
        finally:
            try:
                await self.disarm(force=force, channel=channel)
            except Exception:
                self.driver.log.warning(
                    "Failed to disarm UAV after arming temporarily",
                    extra={"id": log_id_for_uav(self)},
                )

    @asynccontextmanager
    async def temporarily_override_rc(
        self, channel: str = Channel.RC
    ) -> AsyncIterator[Callable[[Sequence[int]], Awaitable[None]]]:
        """Creates a context that allows the caller to send RC override messages to
        this drone without affecting others. Upon exiting the context, RC control will
        be released back to the UAV at a best-effort basis. There is currently no way
        to detect failure reliably.
        """
        rc_api = self.driver.app.import_api("rc", RCExtensionAPI)
        state = rc_api.create_state()

        async def update(values: Sequence[int] | None = None) -> None:
            if values is not None:
                state.update(values)

            packet = create_rc_override_packet(state)
            await self.driver.send_packet(packet, self, channel=Channel.PRIMARY)

        try:
            yield update
        finally:
            try:
                state.reset()
                count = 0
                async for _ in periodic(0.1):
                    await update()
                    count += 1
                    if count >= 10:
                        break
            except Exception:
                self.driver.log.warning(
                    "Failed to release RC control back to the UAV",
                    extra={"id": log_id_for_uav(self)},
                )

    @asynccontextmanager
    async def temporarily_request_messages(
        self, messages: dict[int, float]
    ) -> AsyncIterator[None]:
        """Temporarily requests the UAV to send a given set of messages while
        the execution is in the context, resetting the messages upon exiting
        the context. Resetting is done at a best-effort basis; failures will be
        ignored.

        Parameters:
            messages: a dict mapping MAVLink message IDs to their corresponding
                stream rates in Hz
        """
        successful = []
        try:
            for message, rate in messages.items():
                success = await self.driver.send_command_long(
                    self,
                    MAVCommand.SET_MESSAGE_INTERVAL,
                    message,
                    1000000 / rate,  # one per second
                )
                if success:
                    successful.append(message)
                else:
                    raise RuntimeError(
                        f"UAV rejected message stream rate of {rate} Hz for "
                        f"message {message}"
                    )
            yield
        finally:
            failed = []
            for message in successful:
                try:
                    await self.driver.send_command_long(
                        self,
                        MAVCommand.SET_MESSAGE_INTERVAL,
                        message,
                        0,  # off
                    )
                except Exception:
                    failed.append(message)

            for message in failed:
                self.driver.log.warning(
                    f"Failed to reset data stream rate(s) for message(s) {message}",
                    extra={"id": log_id_for_uav(self)},
                )

    @asynccontextmanager
    async def temporarily_set_mode(
        self, mode: int | str, *, channel: str = Channel.PRIMARY
    ) -> AsyncIterator[None]:
        """Temporarily requests the UAV to switch to the given flight mode while the
        execution is in the context, resetting to the previous flight mode upon exiting
        the context. Resetting is done at a best-effort basis; failures will be
        ignored.

        Args:
            mode: the custom flight mode to switch to
            channel: the communication channel to use
        """
        # Wait at most 5 seconds for a heartbeat so we can store what the current
        # flight mode is
        tries = 5
        while tries > 0:
            heartbeat = self.get_last_message(MAVMessageType.HEARTBEAT)
            if heartbeat is not None:
                break
            await sleep(1)
            tries -= 1

        if heartbeat is None:
            raise RuntimeError(
                "Failed to get heartbeat from UAV to determine current flight mode"
            )

        try:
            await self.set_mode(mode, channel=channel)
            yield
        finally:
            base_mode = heartbeat.base_mode
            custom_mode = heartbeat.custom_mode
            success = await self.driver.send_command_long(
                self,
                MAVCommand.DO_SET_MODE,
                param1=float(base_mode),
                param2=float(custom_mode),
                channel=channel,
            )
            if not success:
                self.driver.log.warning(
                    f"UAV rejected to restore flight mode after a temporary "
                    f"mode change (base mode {base_mode}, custom mode {custom_mode})",
                    extra={"id": log_id_for_uav(self)},
                )

    @asynccontextmanager
    async def temporarily_set_parameters(
        self, parameters: Sequence[tuple[str, float]]
    ) -> AsyncIterator[None]:
        """Temporarily sets the given parameters on the UAV while the execution is in
        the context, resetting to the previous values upon exiting the context.
        Resetting is done at a best-effort basis; failures will be ignored.

        Args:
            parameters: a sequence of (parameter name, value) pairs to set. The order
                matters: parameters will be attempted to set in this order and reset
                to their values in the reverse order
        """
        previous_values: Sequence[tuple[str, float]] = []
        failed_to_restore: list[str] = []
        try:
            for name, value in parameters:
                old_value = await self.get_parameter(name)
                await self.set_parameter(name, value)
                previous_values.append((name, float(old_value)))
            yield
        finally:
            for name, value in reversed(previous_values):
                try:
                    await self.set_parameter(name, value)
                except Exception:
                    failed_to_restore.append(name)

            if failed_to_restore:
                self.driver.log.warning(
                    f"Failed to reset parameter(s) {failed_to_restore} after temporary "
                    f"parameter change",
                    extra={"id": log_id_for_uav(self)},
                )

    async def trigger_camera_shutter(self) -> None:
        """Asks the UAV to trigger the camera shutter (if it has a camera)."""
        success = await self.driver.send_command_long(
            self,
            MAVCommand.DO_DIGICAM_CONTROL,
            param5=1,
        )
        if not success:
            raise RuntimeError("Failed to trigger camera shutter")

    async def upload_show(self, show: ShowSpecification) -> None:
        coordinate_system = get_coordinate_system_from_show_specification(show)
        if coordinate_system.type != "nwu":
            raise RuntimeError("Only NWU coordinate systems are supported")

        altitude_reference = get_altitude_reference_from_show_specification(show)
        light_program = get_light_program_from_show_specification(show)
        trajectory = get_trajectory_from_show_specification(show)
        geofence = get_geofence_configuration_from_show_specification(show)

        pyro_program = None
        rth_plan = None
        yaw_setpoints = None
        pro_keys = set(show.keys()).intersection(["pyro", "rthPlan", "yawControl"])
        if pro_keys:
            try:
                api = self.driver.app.import_api("show_pro")
                if not api.loaded:
                    raise RuntimeError(
                        f"Show pro extension is not loaded, neglecting {'and'.join(pro_keys)} from the show"
                    )
            except RuntimeError as ex:
                self.driver.log.warning(str(ex))
            else:
                pyro_program = api.encode_pyro(show)
                rth_plan = api.encode_rth_plan(show)
                yaw_setpoints = api.encode_yaw(show)

        async with SkybrushBinaryShowFile.create_in_memory() as show_file:
            await show_file.add_trajectory(trajectory)
            await show_file.add_encoded_light_program(light_program)
            if pyro_program:
                await show_file.add_encoded_event_list(pyro_program)
            if rth_plan:
                await show_file.add_encoded_rth_plan(rth_plan)
            if yaw_setpoints:
                await show_file.add_encoded_yaw_setpoints(yaw_setpoints)
            await show_file.finalize()
            data = show_file.get_contents()

        await self._replace_show_in_slot(data)
        await self._configure_show_frame_and_reload(
            coordinate_system, altitude_reference, geofence
        )

    async def upload_gdm_show(self, data: bytes, config: ShowSpecification) -> None:
        """Uploads a validated `.gdmb` to the drone's show slot, then
        configures the show frame and the geofence and reloads the show, as
        `upload_show()` does for `.skyb`.

        Parameters:
            data: the `.gdmb` bytes, already validated against the show hash
            config: show-level settings with `coordinateSystem`,
                `amslReference` and `geofence`, as in a `__show_upload`
                specification
        """
        # Parse everything before touching the vehicle
        coordinate_system = get_coordinate_system_from_show_specification(config)
        if coordinate_system.type != "nwu":
            raise RuntimeError("Only NWU coordinate systems are supported")
        altitude_reference = get_altitude_reference_from_show_specification(config)
        geofence = get_geofence_configuration_from_show_specification(config)

        await self._replace_show_in_slot(data)
        await self._configure_show_frame_and_reload(
            coordinate_system, altitude_reference, geofence
        )

    async def _replace_show_in_slot(self, data: bytes) -> None:
        """Replaces the show on the drone with the given `.skyb` or `.gdmb`
        file, in the drone's single show slot `/axio/show.bin` (see
        `show_slot.py` for the sequence and why).

        Raises:
            ShowUploadRefusedError: if the drone is armed or its firmware does
                not support the show slot; nothing has been written then.
                Retrying cannot fix these.
            RuntimeError: if the drone's state or `SHOW_SLOT_VER` could not be
                read; nothing has been written then either
        """
        self._ensure_disarmed_for_show_upload()
        await self._ensure_show_slot_supported()
        # The version read can take several retries: check again before writing
        self._ensure_disarmed_for_show_upload()

        async with MAVFTP.use_for_uav(self) as ftp:
            await write_show_slot(ftp, data)

    def _ensure_disarmed_for_show_upload(self) -> None:
        """Refuses a show upload unless the latest heartbeat says that the
        motors are disarmed.
        """
        heartbeat = self.get_last_message(MAVMessageType.HEARTBEAT)
        if heartbeat is None:
            raise RuntimeError(
                "No heartbeat from the drone yet; cannot tell whether it is armed"
            )
        if heartbeat.base_mode & MAVModeFlag.SAFETY_ARMED.value:
            raise ShowUploadRefusedError(
                "E_ARMED", "The drone is armed; disarm it before uploading a show."
            )

    async def _ensure_show_slot_supported(self) -> None:
        """Refuses to go on unless the firmware implements the show slot this
        server writes (`SHOW_SLOT_VER`).
        """
        version = await self._read_show_slot_version()
        self._report_show_slot_support(version)
        check_show_slot_version(version)

    async def _read_show_slot_version(self) -> float | None:
        """Reads `SHOW_SLOT_VER` from the drone.

        Firmware with the show slot answers a missing parameter with
        PARAM_ERROR. Older firmware ignores a request for a parameter it does
        not have, which looks exactly like a lost packet, and ArduPilot also
        drops parameter requests while its request queue is full. So when
        `SHOW_SLOT_VER` gets no reply, `SHOW_ORIENTATION` is read instead,
        which every drone show firmware has (the `.skyb` upload has always
        configured it), and then `SHOW_SLOT_VER` once more: only if the drone
        answers the first and still not the second does it lack the slot.
        (`SYSID_THISMAV` would not do: ArduPilot 4.7 renamed it.)

        Returns:
            the slot version, or `None` if the firmware has no such parameter

        Raises:
            RuntimeError: if the drone answered neither parameter
        """
        try:
            return await self.get_parameter(SHOW_SLOT_VERSION_PARAMETER)
        except ParameterNotFoundError:
            return None
        except TooSlowError:
            pass

        try:
            await self.get_parameter("SHOW_ORIENTATION")
        except TooSlowError:
            raise RuntimeError(
                f"No reply from the drone when reading "
                f"{SHOW_SLOT_VERSION_PARAMETER}; check the link and try again."
            ) from None

        try:
            return await self.get_parameter(SHOW_SLOT_VERSION_PARAMETER)
        except (ParameterNotFoundError, TooSlowError):
            return None

    async def _check_show_slot_support(self) -> None:
        """Reads `SHOW_SLOT_VER` after the drone (re)connected, so that
        drones whose firmware lacks the show slot are flagged before anyone
        tries to upload a show (a partially flashed fleet shows up in the UAV
        list instead of failing one upload at a time).

        A drone that does not answer keeps its previous state: a lost reply
        is not evidence either way.
        """
        # Give the drone time to boot before asking, like the mandatory custom
        # mode does
        await sleep(5)
        try:
            version = await self._read_show_slot_version()
        except Exception:
            return
        self._report_show_slot_support(version)

    def _report_show_slot_support(self, version: float | None) -> None:
        """Flags the drone with `HW_SW_INCOMPATIBLE` while its firmware lacks
        the show slot this server writes, and logs it once when it is found.
        """
        supported = version == SHOW_SLOT_VERSION
        code = FlockwaveErrorCode.HW_SW_INCOMPATIBLE
        was_flagged = code in self._status.errors
        if was_flagged == (not supported):
            return

        self.ensure_error(code, present=not supported)
        self.update_status()
        self.notify_updated()

        if not supported:
            found = "no" if version is None else f"version {version:g} of"
            self.driver.log.warning(
                f"Firmware has {found} {SHOW_SLOT_VERSION_PARAMETER}, not "
                f"{SHOW_SLOT_VERSION}: this drone refuses show uploads until it "
                f"is flashed with show slot support",
                extra={"id": log_id_for_uav(self)},
            )

    async def _configure_show_frame_and_reload(
        self,
        coordinate_system: FlatEarthToGPSCoordinateTransformation,
        altitude_reference: float | None,
        geofence: GeofenceConfigurationRequest,
    ) -> None:
        """Configures the show origin, orientation, altitude reference and
        geofence after a show file was uploaded, then asks the drone to
        reload its show.
        """
        # We give some time for the filesystem to flush caches etc before
        # asking the drone to reload the show file. There were some reports
        # that sometimes the show file was read only partially, and I suspect
        # this could have been because the filesystem was not flushed fully
        # to the SD card before we tried to reload the show. We could not debug
        # it properly as it happened very rarely.

        # Encode latitude and longitude of show origin
        # TODO(ntamas): this is not entirely accurate due to the back-and-forth
        # conversion happening between floats and ints; sometimes the 7th
        # decimal digit is off by one.
        encoded_lat = int(coordinate_system.origin.lat * 1e7)
        encoded_lon = int(coordinate_system.origin.lon * 1e7)
        encoded_amsl = (
            int(altitude_reference * 1e3)
            if altitude_reference is not None
            else -32768000
        )

        # Try configuring with a single USER_2 command first, falling back to
        # the old parameter-based configuration if USER_2 is not supported.
        try:
            success = await self.driver.send_command_int(
                self,
                MAVCommand.USER_2,
                0,  # command code
                0,  # unused
                0,  # unused
                coordinate_system.orientation,
                encoded_lat,
                encoded_lon,
                encoded_amsl,
            )
        except NotSupportedError:
            success = False

        if not success:
            # Configure show origin, orientation and altitude reference using
            # the old method. There is no version of the firmware that would
            # support SHOW_ORIGIN_AMSL but does not support the new-style
            # configuration method so we raise an error if the user tries to
            # set an AMSL value
            if altitude_reference is not None:
                raise NotSupportedError(
                    "AMSL-based control is not supported in this firmware"
                )

            orientation = coordinate_system.orientation % 360
            await self.set_parameter("SHOW_ORIGIN_LAT", encoded_lat)
            await self.set_parameter("SHOW_ORIGIN_LNG", encoded_lon)
            await self.set_parameter("SHOW_ORIENTATION", orientation)

        # Configure and enable geofence
        await self.configure_geofence(geofence)

        # Ask drone to reload show file now that we are done with everything
        # else
        await self.reload_show()

    async def wait_until_connected(self) -> None:
        """Waits until the UAV becomes connected (i.e. when we see the next
        heartbeat message from the drone).

        Returns immediately if the drone is currently considered connected.
        """
        if self._connection_state is not ConnectionState.CONNECTED:
            await self._connected_event.wait()

    def _configure_data_streams_soon(self, force: bool = False) -> None:
        """Schedules a call to configure the data streams that we want to receive
        from the UAV, as soon as possible.

        Parameters:
            force: when `False` and a configuration request has been scheduled
                recently, the call will be ignored. When `True`, repeated attempts
                to configure the data streams will all be processed.
        """
        if not force and self._last_data_stream_configuration_attempted_at:
            now = monotonic()
            if now - self._last_data_stream_configuration_attempted_at < 5:
                return

        self.driver.run_in_background(self._configure_data_streams)
        self._last_data_stream_configuration_attempted_at = monotonic()

    async def _configure_data_streams(self) -> None:
        """Configures the data streams that we want to receive from the UAV."""
        success = False

        # We give ourselves 60 seconds to configure everything. Most of the
        # internal functions time out on their own anyway
        with move_on_after(60):
            self._configuring_data_streams = True
            try:
                await self._configure_data_streams_with_fine_grained_commands()
                success = True
            except NotSupportedError:
                await self._configure_data_streams_with_legacy_commands()
                success = True
            except TooSlowError:
                # attempt timed out, even after retries, so we just give up
                pass
            except FutureCancelled:
                # This is okay, server is shutting down
                return
            finally:
                self._configuring_data_streams = False

        # In case of a failure, we only print a warning here. Soon the GCS will
        # realize again that it is not receiving status updates from the drone
        # and will attempt to configure again.
        if not success:
            self.driver.log.warning(
                "Failed to configure data stream rates, trying again later",
                extra={"id": log_id_for_uav(self)},
            )

    async def _configure_data_streams_with_fine_grained_commands(self) -> None:
        """Configures the intervals of the messages that we want to receive from
        the UAV using the newer `SET_MESSAGE_INTERVAL` MAVLink command.
        """
        stream_rates = [
            (MAVMessageType.SYS_STATUS, 1),
            (MAVMessageType.EXTENDED_SYS_STATE, 1),
            (MAVMessageType.GPS_RAW_INT, 1),
            (MAVMessageType.GLOBAL_POSITION_INT, 2),
        ]

        for message_id, interval_hz in stream_rates:
            success = await self.driver.send_command_long(
                self,
                MAVCommand.SET_MESSAGE_INTERVAL,
                param1=message_id,
                param2=1000000 / interval_hz,
            )

            if not success:
                self.driver.log.warning(
                    f"Failed to configure data stream rate for message {message_id}",
                    extra={"id": log_id_for_uav(self)},
                )

    async def _configure_data_streams_with_legacy_commands(self) -> None:
        """Configures the data streams that we want to receive from the UAV
        using the deprecated `REQUEST_DATA_STREAM` MAVLink command.
        """
        # TODO(ntamas): this is unsafe; there are no confirmations for
        # REQUEST_DATA_STREAM commands so we never know if we succeeded or
        # not
        await self.driver.send_packet(
            spec.request_data_stream(req_stream_id=0, req_message_rate=0, start_stop=0),
            target=self,
        )

        # EXTENDED_STATUS: we need SYS_STATUS from it for the general status
        # flags and GPS_RAW_INT for the GPS fix info.
        await self.driver.send_packet(
            spec.request_data_stream(
                req_stream_id=MAVDataStream.EXTENDED_STATUS,
                req_message_rate=1,
                start_stop=1,
            ),
            target=self,
        )

        # POSITION: we need GLOBAL_POSITION_INT for position and velocity
        await self.driver.send_packet(
            spec.request_data_stream(
                req_stream_id=MAVDataStream.POSITION,
                req_message_rate=2,
                start_stop=1,
            ),
            target=self,
        )

    async def _configure_mandatory_custom_mode(self) -> None:
        """Sets the drone to its mandatory custom mode after connection; used
        only for local experimentation with the SITL simulator where it is
        convenient to set up a custom mode in advance without an RC.
        """
        await sleep(2)

        if self.driver.mandatory_custom_mode is None:
            return

        try:
            await self.set_mode(self.driver.mandatory_custom_mode)
        except TooSlowError:
            self.driver.log.warning(
                "Failed to configure custom mode; no response in time",
                extra={"id": log_id_for_uav(self)},
            )
        except Exception:
            self.driver.log.exception(
                "Failed to configure custom mode", extra={"id": log_id_for_uav(self)}
            )

    def _handle_reboot(self) -> None:
        """Handles a reboot event on the autopilot and attempts to re-initialize
        the data streams.
        """
        if not self.driver.assume_data_streams_configured:
            self._configure_data_streams_soon(force=True)

        # No need to request the autopilot capabilities here; we do it after
        # every heartbeat if we don't have them yet. See the comment in
        # `self._request_autopilot_capabilities()` for an explanation.

        if self.driver.mandatory_custom_mode is not None:
            # Don't set the mode immediately because the drone might not
            # respond right after bootup
            self.driver.run_in_background(self._configure_mandatory_custom_mode)

        # Reset our internal state object of the compass calibration procedure
        self.compass_calibration.reset()

    def invalidate_version_info(self) -> None:
        """Clears the cached autopilot firmware version information.

        Called when the connection is lost and after a firmware update, so a
        reflashed or replaced flight controller is never reported with the
        identity cached before. Unless `autopilot_type` is configured, the next
        heartbeat requests it again.
        """
        self._last_messages.pop(MAVMessageType.AUTOPILOT_VERSION, None)

    async def _request_autopilot_capabilities(self) -> bool:
        """Sends a request to the autopilot to send its capabilities via MAVLink
        in a separate packet.

        Returns successfully when the drone has acknowledged the command.

        Returns:
            whether the request was sent successfully and it was acknowledged by the
            drone. Since the autopilot version is still sent in a separate message,
            returning successfully from this function does not necessarily mean that we
            have received the capabilities, but at least we know that the drone is alive
            and it understood what we wanted.
        """
        try:
            success = await self.driver.send_command_long(
                self, MAVCommand.REQUEST_AUTOPILOT_CAPABILITIES, param1=1
            )
        except FutureCancelled:
            # This is okay, server is shutting down; pretend that the result is a
            # success
            return True
        except TooSlowError:
            self.driver.log.warning(
                "Failed to request autopilot capabilities; no confirmation "
                "received in time",
                extra={"id": log_id_for_uav(self)},
            )
            return False

        if not success:
            self.driver.log.warning(
                "UAV rejected to send autopilot capabilities",
                extra={"id": log_id_for_uav(self)},
            )

        return success

    async def _request_autopilot_capabilities_and_ignore_result(self) -> None:
        """Sends a request to the autopilot to send its capabilities via MAVLink
        in a separate packet, and then ignore whether the request succeeded or not.
        """
        await self._request_autopilot_capabilities()

    def _get_previous_copy_of_message(
        self, message: MAVLinkMessage
    ) -> MAVLinkMessage | None:
        """Returns the previous copy of this MAVLink message, or `None` if we
        have not observed such a message yet.
        """
        record = self._get_previous_record_of_message(message)
        return record.message if record else None

    def _get_previous_record_of_message(
        self, message: MAVLinkMessage
    ) -> MAVLinkMessageRecord | None:
        """Returns the previous copy of this MAVLink message and its timestamp,
        or `None` if we have not observed such a message yet.
        """
        return self._last_messages.get(message.get_msgId())

    async def _set_armed_state(
        self, armed: bool, *, force: bool = False, channel: str = Channel.PRIMARY
    ) -> None:
        if not await self.driver.send_command_long(
            self,
            MAVCommand.COMPONENT_ARM_DISARM,
            1 if armed else 0,
            FORCE_MAGIC if force else 0,
            channel=channel,
        ):
            raise RuntimeError(
                "Failed to arm the motors" if armed else "Failed to disarm the motors"
            )

    def _update_status_timestamp(self) -> None:
        self._status.armed = self.get_armed_state()
        super()._update_status_timestamp()

    def _set_connection_state(
        self, value: ConnectionState, heartbeat: MAVLinkMessage | None
    ) -> None:
        if value is ConnectionState.DISCONNECTED:
            self._last_drone_show_status_at = None

        if self._connection_state is value:
            return

        if value is ConnectionState.CONNECTED:
            if self._connection_state is ConnectionState.SLEEPING:
                # Clear any previously stored GPS coordinate, velocity,
                # attitude and heading info
                self.update_status(
                    position=None,
                    position_xyz=None,
                    velocity=None,
                    velocity_xyz=None,
                    attitude=None,
                    heading=None,
                )

        self._connection_state = value

        if value is ConnectionState.DISCONNECTED:
            # Revert to the lowest MAVLink version that we support in case the UAV
            # was somehow reset and it does not "understand" MAVLink v2 in its new
            # configuration
            self._reset_mavlink_version()

            # The flight controller may come back reflashed or replaced
            self.invalidate_version_info()

        elif value is ConnectionState.CONNECTED:
            # We assume that the autopilot type stays the same even if we lost
            # contact with the drone or if it was rebooted. However, if we do not
            # know the autopilot type yet, we create an instance based on the
            # heartbeat
            if isinstance(self._autopilot, UnknownAutopilot) and heartbeat is not None:
                autopilot_cls = Autopilot.from_heartbeat(heartbeat)
                self._autopilot = autopilot_cls()

            if self._was_probably_rebooted_after_reconnection():
                if not self._first_connection:
                    self.driver.log.warning(
                        f"UAV {self.id} might have been rebooted; reconfiguring"
                    )

                self._first_connection = False
                self._handle_reboot()

            # Flag firmware without the show slot before anyone uploads a
            # show. Every (re)connection re-reads it: the drone may have been
            # reflashed while it was away
            self.driver.run_in_background(self._check_show_slot_support)

            # Send "connected" event to listeners
            event = self._connected_event
            self._connected_event = Event()
            event.set()

    def _store_message(self, message: MAVLinkMessage) -> None:
        """Stores the given MAVLink message in the dictionary that maps
        MAVLink message types to their most recent versions that were seen
        for this UAV.
        """
        self._last_messages[message.get_msgId()].update(message)

    def _get_heartbeat_sys_status_geofence_error_and_motor_state(
        self,
    ) -> tuple[Any, Any, bool, bool]:
        """Returns a tuple indicating whether there is a geofence error and
        whether the motors are currently running, based on the most recent
        HEARTBEAT and SYS_STATUS messages.

        If either message is not available, returns `(False, False)`.

        This function encapsulates some logic that is shared between
        `_update_errors_from_drone_show_status_packet()` and
        `_update_errors_from_sys_status_and_heartbeat()` and it is required
        to update the FlockwaveErrorCode.GEOFENCE_VIOLATION_WARNING flag
        correctly from both places.

        Returns:
            the last heartbeat message, the last SYS_STATUS message, whether
            the SYS_STATUS packet indicated a geofence error, and whether the
            motors are running according to the heartbeat.
        """
        heartbeat = self.get_last_message(MAVMessageType.HEARTBEAT)
        sys_status = self.get_last_message(MAVMessageType.SYS_STATUS)
        if not heartbeat or not sys_status:
            return None, None, False, False

        sensor_mask: int = (
            sys_status.onboard_control_sensors_enabled
            & sys_status.onboard_control_sensors_present
        )
        not_healthy_sensors: int = sensor_mask & (
            # Python has no proper bitwise negation on unsigned integers
            # so we use XOR instead
            sys_status.onboard_control_sensors_health ^ 0xFFFFFFFF
        )
        has_geofence_error = not_healthy_sensors & MAVSysStatusSensor.GEOFENCE.value
        are_motors_running = heartbeat.base_mode & MAVModeFlag.SAFETY_ARMED.value
        return heartbeat, sys_status, bool(has_geofence_error), bool(are_motors_running)

    def _update_errors_from_drone_show_status_packet(self, status: DroneShowStatus):
        """Updates the error codes based on the most recent drone show status
        message.

        The error codes managed by this function are disjoint from the error
        codes managed by `_update_errors_from_sys_status_and_heartbeat()`,
        except for FlockwaveErrorCode.GEOFENCE_VIOLATION_WARNING, which is
        handled in both places because its presence depends on both SYS_STATUS
        and the drone show status packets.
        """
        _, _, has_geofence_error, are_motors_running = (
            self._get_heartbeat_sys_status_geofence_error_and_motor_state()
        )

        errors: dict[int, bool] = {
            FlockwaveErrorCode.TIMESYNC_ERROR.value: status.has_timesync_error,
            FlockwaveErrorCode.FAR_FROM_TAKEOFF_POSITION.value: status.is_misplaced_before_takeoff,
            FlockwaveErrorCode.GEOFENCE_VIOLATION_WARNING.value: (
                # Geofence error reported from SYS_STATUS...
                (has_geofence_error and not are_motors_running)
                # ...or no error reported from SYS_STATUS, but a geofence breach
                # was reported in the firmware-specific status packet
                or (not has_geofence_error and status.is_geofence_breached)
            ),
            FlockwaveErrorCode.ESC_ERROR.value: status.has_high_esc_error_rate,
        }
        self.ensure_errors(errors)

    def _update_errors_from_inactive_state(self) -> None:
        """Updates the error codes in the case when we received a heartbeat
        message that seems to indicate that the drone cannot communicate now.

        Either this function or `_update_errors_from_sys_status_and_heartbeat()`
        will be called for a heartbeat packet but not both. The policy is that
        we clear error codes with a severity less than a "real" error and then
        mark the drone as "sleeping". This way we won't lose genuine error
        codes that happened while the drone was still awake.
        """
        self.clear_errors_up_to_and_including(FlockwaveErrorCode.UNSPECIFIED_WARNING)
        errors = {
            FlockwaveErrorCode.AUTOPILOT_INIT_FAILED.value: False,
            FlockwaveErrorCode.SLEEPING.value: True,
        }
        self.ensure_errors(errors)

    def _update_errors_from_sys_status_and_heartbeat(self) -> None:
        """Updates the error codes based on the most recent HEARTBEAT and
        SYS_STATUS messages. We need both to have an accurate picture of what is
        going on, hence a separate function that is called from both message
        handlers.

        The error codes managed by this function are disjoint from the error
        codes managed by `_update_errors_from_drone_show_status_packet()`,
        except for FlockwaveErrorCode.GEOFENCE_VIOLATION_WARNING, which is
        handled in both places because its presence depends on both SYS_STATUS
        and the drone show status packets. Try to keep things this way as it
        simplifies things.

        This function does _not_ update the timestamp of the status information;
        you need to do it on your own by calling `update_status()` after calling
        this function.
        """
        # This function is called frequently, and Python enums are a bit slow
        # so we optimize enum access by using the 'value' property on them

        heartbeat, sys_status, has_geofence_error, are_motors_running = (
            self._get_heartbeat_sys_status_geofence_error_and_motor_state()
        )
        if not heartbeat or not sys_status:
            return

        # Check error conditions from SYS_STATUS
        sensor_mask: int = (
            sys_status.onboard_control_sensors_enabled
            & sys_status.onboard_control_sensors_present
        )
        not_healthy_sensors: int = sensor_mask & (
            # Python has no proper bitwise negation on unsigned integers
            # so we use XOR instead
            sys_status.onboard_control_sensors_health ^ 0xFFFFFFFF
        )

        has_gyro_error = not_healthy_sensors & (
            MAVSysStatusSensor.GYRO_3D.value | MAVSysStatusSensor.GYRO2_3D.value
        )
        has_mag_error = not_healthy_sensors & (
            MAVSysStatusSensor.MAG_3D.value | MAVSysStatusSensor.MAG2_3D.value
        )
        has_accel_error = not_healthy_sensors & (
            MAVSysStatusSensor.ACCEL_3D.value | MAVSysStatusSensor.ACCEL2_3D.value
        )
        has_baro_error = not_healthy_sensors & (
            MAVSysStatusSensor.ABSOLUTE_PRESSURE.value
            | MAVSysStatusSensor.DIFFERENTIAL_PRESSURE.value
        )
        has_gps_error = not_healthy_sensors & MAVSysStatusSensor.GPS.value
        is_position_lost = self._is_position_lost(heartbeat)
        has_proximity_error = not_healthy_sensors & MAVSysStatusSensor.PROXIMITY.value
        has_motor_error = not_healthy_sensors & (
            MAVSysStatusSensor.MOTOR_OUTPUTS.value
            | MAVSysStatusSensor.REVERSE_MOTOR.value
        )
        # has_geofence_error already parsed above
        has_rc_error = not_healthy_sensors & MAVSysStatusSensor.RC_RECEIVER.value
        has_battery_error = not_healthy_sensors & MAVSysStatusSensor.BATTERY.value
        has_logging_error = not_healthy_sensors & MAVSysStatusSensor.LOGGING.value

        are_motor_outputs_disabled = self._autopilot.are_motor_outputs_disabled(
            heartbeat, sys_status
        )
        # are_motors_running already parsed above
        is_prearm_check_in_progress = self._autopilot.is_prearm_check_in_progress(
            heartbeat, sys_status
        )
        is_returning_home = self._autopilot.is_rth_flight_mode(
            heartbeat.base_mode, heartbeat.custom_mode
        )
        is_in_standby = heartbeat.system_status == MAVState.STANDBY.value

        # The geofence status is a bit of a mess. ArduCopter and PX4 both report
        # geofence violations by marking the geofence sensor as "present,
        # enabled but not healthy". However, if the geofence action is set to
        # "report only" in ArduCopter, it does _not_ consider the geofence
        # sensor as enabled and we never get notifications about geofence
        # breaches (apart from the "Fence breached" STATUSTEXT message, which
        # we ignore because there is no corresponding "Breach resolved" message
        # so we don't know for how long we should mark the geofence breached).
        # That's why our firmware-specific status packet contains a bit to
        # indicate geofence breaches even if the geofence mode is set to
        # "report only" -- but it means that we have _two_ sources to check to
        # determine the error code to use for the geofence.

        show_stage = (
            self._last_skybrush_status_info.stage
            if self._last_skybrush_status_info
            else DroneShowExecutionStage.UNKNOWN
        )

        # We do not use the LANDED error code yet because the current versions
        # of the drone show firmware report "LANDED" for a long time after landing,
        # which means that we would get an all-blue display in Live after a
        # successful show.

        errors: dict[int, Any] = {
            FlockwaveErrorCode.SLEEPING.value: False,
            FlockwaveErrorCode.LANDING.value: show_stage
            is DroneShowExecutionStage.LANDING,
            FlockwaveErrorCode.TAKEOFF.value: show_stage
            is DroneShowExecutionStage.TAKEOFF,
            FlockwaveErrorCode.AUTOPILOT_INIT_FAILED.value: (
                heartbeat.system_status == MAVState.UNINIT.value
            ),
            FlockwaveErrorCode.AUTOPILOT_INITIALIZING.value: (
                heartbeat.system_status == MAVState.BOOT.value
            ),
            FlockwaveErrorCode.UNSPECIFIED_ERROR.value: (
                # RC errors apparently trigger this error condition with
                # ArduCopter if we don't exclude it explicitly
                heartbeat.system_status == MAVState.CRITICAL.value
                and not not_healthy_sensors
                and not has_rc_error
            ),
            FlockwaveErrorCode.UNSPECIFIED_CRITICAL_ERROR.value: (
                heartbeat.system_status == MAVState.EMERGENCY.value
                and not not_healthy_sensors
            ),
            FlockwaveErrorCode.MAGNETIC_ERROR.value: has_mag_error,
            FlockwaveErrorCode.GYROSCOPE_ERROR.value: has_gyro_error,
            FlockwaveErrorCode.ACCELEROMETER_ERROR.value: has_accel_error,
            FlockwaveErrorCode.PRESSURE_SENSOR_ERROR.value: has_baro_error,
            # Indoors there is no GPS: the same code says that the position
            # estimate (UWB through the EKF) is lost
            FlockwaveErrorCode.GPS_SIGNAL_LOST.value: has_gps_error or is_position_lost,
            FlockwaveErrorCode.PROXIMITY_ERROR.value: has_proximity_error,
            FlockwaveErrorCode.MOTOR_MALFUNCTION.value: has_motor_error,
            FlockwaveErrorCode.GEOFENCE_VIOLATION.value: (
                has_geofence_error and are_motors_running
            ),
            FlockwaveErrorCode.GEOFENCE_VIOLATION_WARNING.value: (
                # Geofence error reported from SYS_STATUS...
                (has_geofence_error and not are_motors_running)
                # ...or no error reported from SYS_STATUS, but a geofence breach
                # was reported in the firmware-specific status packet
                or (
                    not has_geofence_error
                    and self._last_skybrush_status_info
                    and self._last_skybrush_status_info.is_geofence_breached
                )
            ),
            FlockwaveErrorCode.DRIFT_FROM_DESIRED_POSITION.value: (
                self._last_skybrush_status_info
                and self._last_skybrush_status_info.is_far_from_expected_position
            ),
            FlockwaveErrorCode.RC_SIGNAL_LOST_WARNING.value: has_rc_error,
            FlockwaveErrorCode.BATTERY_CRITICAL.value: has_battery_error,
            FlockwaveErrorCode.LOGGING_DEACTIVATED.value: has_logging_error,
            FlockwaveErrorCode.DISARMED.value: are_motor_outputs_disabled,
            FlockwaveErrorCode.PREARM_CHECK_IN_PROGRESS.value: is_prearm_check_in_progress,
            # If the motors are not running yet but we are on the ground, ready
            # to fly, we use an informational flag to let the user know
            FlockwaveErrorCode.ON_GROUND.value: not are_motors_running
            and is_in_standby,
            # If the motors are running but we are not in the air yet; we use an
            # informational flag to let the user know
            FlockwaveErrorCode.MOTORS_RUNNING_WHILE_ON_GROUND.value: are_motors_running
            and is_in_standby,
            # Use the special RTH error code if the drone is in RTH or smart RTH mode
            # and its mode index is larger than the standby mode (typically:
            # active, critical, emergency, poweroff, termination)
            FlockwaveErrorCode.RETURN_TO_HOME.value: is_returning_home
            and heartbeat.system_status > MAVState.STANDBY.value,
        }

        # Clear the collected prearm failure messages if the heartbeat and/or
        # the system status shows that we are not in the prearm check phase any
        # more
        if not is_prearm_check_in_progress:
            self._preflight_status.message = "Passed"
            self._preflight_status.result = PreflightCheckResult.PASS

        # Update the error flags as needed
        self.ensure_errors(errors)

    def _update_gps_fix_type_and_satellite_count(
        self, type: OurGPSFixType, num_satellites: int | None
    ) -> None:
        """Updates the GPS fix and the number of satellites in the internal
        GPSFix_ object that is then later used to update the status object of
        the UAV.
        """
        self._gps_fix.type = type
        self._gps_fix.num_satellites = num_satellites

    def _was_probably_rebooted_after_reconnection(self) -> bool:
        """Returns whether the UAV was probably rebooted recently, _assuming_
        that a reconnection event happened.

        This function _must_ be called only after a reconnection event. Right
        now we always return `False`, but we could implement a more sophisticated
        check in the future based on the `SYSTEM_TIME` messages and whether the
        `time_boot_ms` timestamp has decreased.
        """
        return False
