"""Tests of when the MAVLink driver sends an unacknowledged command again."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest
from trio import TooSlowError, current_time, sleep_forever

from flockwave.server.ext.mavlink.driver import MAVLinkDriver, MAVLinkUAV
from flockwave.server.ext.mavlink.enums import MAVCommand, MAVResult


class Link:
    """Link that loses every command before the given attempt."""

    def __init__(self, answered_attempt: int | None = None) -> None:
        self.answered_attempt = answered_attempt
        self.sent_at: list[float] = []
        self.confirmations: list[int] = []

    async def send_packet(self, spec, target, **kwds) -> Any:
        self.sent_at.append(current_time())
        self.confirmations.append(spec[1]["confirmation"])
        if len(self.sent_at) == self.answered_attempt:
            return SimpleNamespace(result=MAVResult.ACCEPTED)
        await sleep_forever()


def create_uav(link: Link) -> MAVLinkUAV:
    driver = MAVLinkDriver()
    driver.send_packet = link.send_packet  # type: ignore[method-assign]
    return MAVLinkUAV("1", driver=driver)


@pytest.mark.parametrize(
    ("command", "param1"),
    [
        (MAVCommand.DO_SET_MODE, 1),
        (MAVCommand.NAV_LAND, 0),
        (MAVCommand.NAV_RETURN_TO_LAUNCH, 0),
        (MAVCommand.COMPONENT_ARM_DISARM, 0),
    ],
)
async def test_safe_commands_are_sent_again_soon(
    command: MAVCommand, param1: int, autojump_clock
) -> None:
    link = Link(answered_attempt=5)
    uav = create_uav(link)

    assert await uav.driver.send_command_long(uav, command, param1)
    assert link.sent_at == pytest.approx([0, 0.5, 1.5, 3.5, 5.5])
    assert link.confirmations == [0, 1, 1, 1, 1]


@pytest.mark.parametrize(
    ("command", "param1"),
    [
        (MAVCommand.COMPONENT_ARM_DISARM, 1),
        (MAVCommand.NAV_TAKEOFF, 0),
        (MAVCommand.DO_MOTOR_TEST, 1),
        (MAVCommand.PREFLIGHT_REBOOT_SHUTDOWN, 1),
        (MAVCommand.PREFLIGHT_CALIBRATION, 0),
        (MAVCommand.DO_START_MAG_CAL, 0),
        (MAVCommand.SET_MESSAGE_INTERVAL, 1),
        (MAVCommand.USER_1, 0),
    ],
)
async def test_other_commands_keep_the_default_timeout(
    command: MAVCommand, param1: int, autojump_clock
) -> None:
    link = Link(answered_attempt=3)
    uav = create_uav(link)

    assert await uav.driver.send_command_long(uav, command, param1)
    assert link.sent_at == pytest.approx([0, 2, 4])


async def test_explicit_timeout_and_retries_are_respected(autojump_clock) -> None:
    link = Link()
    uav = create_uav(link)

    with pytest.raises(TooSlowError):
        await uav.driver.send_command_long(
            uav, MAVCommand.NAV_LAND, timeout=1, retries=2
        )
    assert link.sent_at == pytest.approx([0, 1, 2])
    assert current_time() == pytest.approx(3)
