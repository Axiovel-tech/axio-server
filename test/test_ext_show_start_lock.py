from time import time
from types import SimpleNamespace

from pytest import raises

from flockwave.server.ext.show.clock import ShowClock
from flockwave.server.ext.show.extension import DroneShowExtension

hub = SimpleNamespace(
    acknowledge=lambda message, outcome=True, reason=None: (outcome, reason)
)


def setcfg(extension: DroneShowExtension, start: dict):
    message = SimpleNamespace(body={"configuration": {"start": start}})
    return extension.handle_SHOW_SETCFG(message, None, hub)


def show_starting_at(
    start_time: float, duration: float = 60, *, authorized: bool = True
) -> DroneShowExtension:
    extension = DroneShowExtension()
    extension._clock = ShowClock()
    extension._clock_sync.point_of_no_return_seconds = -10
    extension._config.update_from_json(
        {
            "start": {
                "time": start_time,
                "clock": None,
                "method": "auto",
                "authorized": authorized,
            },
            "duration": duration,
        }
    )
    extension._clock.start_time = start_time
    return extension


def test_start_moves_are_refused_from_the_point_of_no_return_to_the_end():
    start_time = time() + 5
    extension = show_starting_at(start_time)
    assert extension._is_start_locked()

    outcome, reason = setcfg(extension, {"time": start_time + 30, "clock": None})
    assert not outcome
    assert reason == (
        "The start is locked from T-10 s; only abort (clear the start or revoke "
        "the authorization) is possible"
    )
    assert extension._config.start_time_on_clock == start_time

    with raises(RuntimeError, match="locked"):
        extension._schedule_start(start_time + 30)

    # Control re-sends the unchanged start with other changes
    assert setcfg(extension, {"time": start_time, "authorized": True}) == (True, None)
    assert extension._config.authorized_to_start

    # Switching to the RC start would stop the music but not the drones
    outcome, _ = setcfg(extension, {"time": start_time, "method": "rc"})
    assert not outcome
    assert extension._config.start_method.value == "auto"

    # The abort
    assert setcfg(extension, {"time": None}) == (True, None)
    assert extension._config.start_time_on_clock is None


def test_the_start_of_a_show_that_is_not_authorized_is_never_locked():
    start_time = time() + 5
    extension = show_starting_at(start_time, authorized=False)
    assert not extension._is_start_locked()
    assert setcfg(extension, {"time": start_time + 30}) == (True, None)
    assert extension._config.start_time_on_clock == start_time + 30


def test_an_update_that_revokes_the_authorization_may_move_a_locked_start():
    start_time = time() + 5
    extension = show_starting_at(start_time)
    assert extension._is_start_locked()
    assert setcfg(extension, {"time": start_time + 30, "authorized": False}) == (
        True,
        None,
    )
    assert extension._config.start_time_on_clock == start_time + 30


def test_start_moves_are_accepted_before_the_point_of_no_return_and_after_the_end():
    for start_time in (time() + 11, time() - 61):
        extension = show_starting_at(start_time)
        assert not extension._is_start_locked()
        assert setcfg(extension, {"time": start_time + 30}) == (True, None)
        assert extension._config.start_time_on_clock == start_time + 30

    extension = show_starting_at(time() - 61, duration=60)
    extension._schedule_start(time() + 60)


def test_a_show_drone_that_is_not_ready_only_warns_the_operator_once():
    import logging

    from flockwave.server.model.log import Severity

    start_time = time() + 15
    extension = show_starting_at(start_time)
    extension._config.update_from_json(
        {"start": {"authorized": True, "authorizationScope": "live"}}
    )
    messages = []
    extension.log = logging.getLogger("test_ext_show_start_lock")
    extension.app = SimpleNamespace(  # type: ignore[assignment]
        request_to_send_SYS_MSG_message=lambda message, severity: messages.append(
            (message, severity)
        ),
    )

    extension._warn_start_not_ready("3: it is not connected")
    extension._warn_start_not_ready("3: it is not connected")

    config = extension._config
    assert config.start_time_on_clock is not None
    assert config.authorized_to_start
    assert config.authorization_scope.value == "live"
    assert messages == [
        (
            "Not every drone of the show is ready: 3: it is not connected",
            Severity.WARNING,
        )
    ]

    extension._warn_start_not_ready("4: the server does not know it")
    assert len(messages) == 2
