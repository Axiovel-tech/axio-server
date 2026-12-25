"""Tests of how the MAVLink extension keeps track of the connection to a UAV
and sets the UAV up on a link that loses packets.
"""

from __future__ import annotations

from collections.abc import Callable
from logging import getLogger
from math import inf

import pytest
from blinker import Signal
from flockwave.protocols.mavlink.introspection import import_dialect
from trio import CancelScope, TooSlowError, current_time, sleep, sleep_forever

from flockwave.server.ext.mavlink import driver as driver_module
from flockwave.server.ext.mavlink import tasks as tasks_module
from flockwave.server.ext.mavlink.driver import MAVLinkDriver, MAVLinkUAV
from flockwave.server.ext.mavlink.enums import MAVCommand, MAVMessageType
from flockwave.server.ext.mavlink.tasks import check_uavs_alive

DIALECT = import_dialect("ardupilotmega")

STREAMS = [
    MAVMessageType.SYS_STATUS,
    MAVMessageType.EXTENDED_SYS_STATE,
    MAVMessageType.GPS_RAW_INT,
    MAVMessageType.GLOBAL_POSITION_INT,
]


class SilentDriver(MAVLinkDriver):
    """Driver whose commands get no answer, unless told otherwise."""

    def __init__(self, nursery) -> None:
        super().__init__()
        self.log = getLogger("test")
        self.scopes: list[CancelScope] = []
        self.commands: list[tuple[int, float]] = []
        self.respond: Callable[[], bool] | None = None
        self.run_in_background = lambda func: nursery.start_soon(self._run, func)

    async def _run(self, func) -> None:
        with CancelScope() as scope:
            self.scopes.append(scope)
            await func()

    async def send_command_long(self, target, command_id, param1=0, *args, **kwds):
        self.commands.append((command_id, param1))
        if self.respond is None:
            await sleep_forever()
            raise AssertionError
        await sleep(0.1)
        return self.respond()

    def count(self, command: MAVCommand) -> int:
        return sum(command_id == command for command_id, _ in self.commands)

    @property
    def streams(self) -> list[float]:
        """The message streams that were configured, in order."""
        return [
            message
            for command_id, message in self.commands
            if command_id == MAVCommand.SET_MESSAGE_INTERVAL and message in STREAMS
        ]


@pytest.fixture
def driver(nursery, monkeypatch) -> SilentDriver:
    monkeypatch.setattr(driver_module, "monotonic", lambda: 1000 + current_time())
    monkeypatch.setattr(tasks_module, "monotonic", lambda: 1000 + current_time())
    return SilentDriver(nursery)


@pytest.fixture
def uav(driver: SilentDriver) -> MAVLinkUAV:
    uav = MAVLinkUAV("1", driver=driver)
    uav.notify_updated = lambda: None  # type: ignore[method-assign]
    # Reads the show parameters on every connection, not tested here
    uav._check_show_slot_support = lambda: sleep(0)  # type: ignore[method-assign]
    return uav


def heartbeat(uav: MAVLinkUAV) -> None:
    message = DIALECT.MAVLink_heartbeat_message(
        type=DIALECT.MAV_TYPE_QUADROTOR,
        autopilot=DIALECT.MAV_AUTOPILOT_ARDUPILOTMEGA,
        base_mode=0,
        custom_mode=0,
        system_status=DIALECT.MAV_STATE_STANDBY,
        mavlink_version=3,
    )
    message.pack(DIALECT.MAVLink(None, srcSystem=1, srcComponent=1))
    uav.handle_message_heartbeat(message)


def sys_status(uav: MAVLinkUAV) -> None:
    uav._store_message(DIALECT.MAVLink_sys_status_message(*([0] * 13)))


def show_status(uav: MAVLinkUAV) -> None:
    uav._last_drone_show_status_at = driver_module.monotonic()


async def heartbeats(uav: MAVLinkUAV, seconds: int) -> None:
    for _ in range(seconds):
        heartbeat(uav)
        await sleep(1)


@pytest.mark.parametrize("message", [sys_status, show_status])
async def test_uav_stays_connected_while_its_status_messages_arrive(
    message, uav: MAVLinkUAV, nursery, autojump_clock
) -> None:
    nursery.start_soon(check_uavs_alive, [uav], Signal(), getLogger("test"))
    heartbeat(uav)
    for _ in range(12):
        message(uav)
        await sleep(1)
        assert uav.is_connected

    await sleep(5)
    assert not uav.is_connected

    # Only a heartbeat tells whether the UAV is ready to communicate
    message(uav)
    await sleep(1)
    assert not uav.is_connected
    heartbeat(uav)
    assert uav.is_connected


async def test_capabilities_are_requested_once_at_a_time(
    uav: MAVLinkUAV, driver: SilentDriver, autojump_clock
) -> None:
    await heartbeats(uav, 10)
    assert driver.count(MAVCommand.REQUEST_AUTOPILOT_CAPABILITIES) == 1


def reject() -> bool:
    return False


def time_out() -> bool:
    raise TooSlowError


@pytest.mark.parametrize("end", [reject, time_out, "cancel"])
async def test_capabilities_are_requested_again_after_a_failed_request(
    end, uav: MAVLinkUAV, driver: SilentDriver, autojump_clock
) -> None:
    if end == "cancel":
        await heartbeats(uav, 3)
        for scope in driver.scopes:
            scope.cancel()
        await heartbeats(uav, 2)
    else:
        driver.respond = end
        await heartbeats(uav, 4)

    assert driver.count(MAVCommand.REQUEST_AUTOPILOT_CAPABILITIES) == 2


async def test_streams_are_configured_once_at_a_time(
    uav: MAVLinkUAV, driver: SilentDriver, autojump_clock
) -> None:
    await heartbeats(uav, 30)
    assert driver.streams == STREAMS[:1]

    # The attempt gives up after a minute and the next heartbeats try again
    await heartbeats(uav, 40)
    assert driver.streams == 2 * STREAMS[:1]


async def test_reboot_during_the_stream_configuration_starts_it_again(
    uav: MAVLinkUAV, driver: SilentDriver, caplog, autojump_clock
) -> None:
    assert uav.get_age_of_message(MAVMessageType.SYS_STATUS) == inf
    driver.respond = lambda: True
    heartbeat(uav)
    await sleep(0.25)
    assert driver.streams == STREAMS[:3]

    uav.notify_disconnection()
    heartbeat(uav)
    await sleep(2)
    assert driver.streams == STREAMS[:3] + STREAMS
    assert "Failed to configure" not in caplog.text

    # Nothing is left behind that would block the next attempt
    driver.commands.clear()
    await sleep(5)
    await heartbeats(uav, 2)
    assert driver.streams == STREAMS
