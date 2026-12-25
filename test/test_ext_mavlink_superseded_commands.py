"""A newer flight command to a drone cancels the retries of the older one, so
an unacknowledged Hold cannot put a drone back into GUIDED after a Land."""

from types import SimpleNamespace

import pytest
import trio
import trio.testing

from flockwave.server.ext.mavlink.autopilots import ArduPilot
from flockwave.server.ext.mavlink.driver import MAVLinkDriver, MAVLinkUAV
from flockwave.server.ext.mavlink.enums import ConnectionState, MAVCommand, MAVResult
from flockwave.server.model.transport import TransportOptions

BROADCAST = TransportOptions.from_json({"broadcast": True})


@pytest.fixture
def autojump_clock():
    return trio.testing.MockClock(autojump_threshold=0)


def make_driver():
    """A driver with one connected ArduCopter that never acknowledges a mode
    change and acknowledges anything else at once, and silence after every
    broadcast."""
    driver = MAVLinkDriver()
    driver.log = SimpleNamespace(warning=lambda message: None)  # type: ignore[assignment]
    uav = MAVLinkUAV("1", driver=driver)
    uav._autopilot = ArduPilot()
    uav._connection_state = ConnectionState.CONNECTED
    sent = []

    async def send_packet(spec, target, wait_for_response=None, channel=None):
        command = spec[1]["command"]
        sent.append((trio.current_time(), command))
        if command == MAVCommand.DO_SET_MODE:
            await trio.sleep_forever()
        return SimpleNamespace(command=command, result=MAVResult.ACCEPTED)

    async def collect(spec, uavs, reply, *, timeout, channel=None):
        sent.append((trio.current_time(), spec[1]["command"]))
        await trio.sleep(timeout)
        return {}

    driver.send_packet = send_packet  # type: ignore[assignment]
    driver.broadcast_packet_and_collect_replies = collect  # type: ignore[assignment]
    return driver, uav, sent


async def outcome(awaitable, into: list) -> None:
    try:
        into.append(await awaitable)
    except Exception as ex:
        into.append(ex)


async def test_land_cancels_the_retries_of_an_unacknowledged_hold(autojump_clock):
    driver, uav, sent = make_driver()
    hold = []

    async with trio.open_nursery() as nursery:
        nursery.start_soon(outcome, driver.send_hover_signal([uav])[uav], hold)
        await trio.sleep(3)
        landed_at = trio.current_time()
        assert await driver.send_landing_signal([uav])[uav] is None

    assert [cmd for at, cmd in sent if at < landed_at] == [MAVCommand.DO_SET_MODE] * 2
    assert [cmd for at, cmd in sent if at >= landed_at] == [MAVCommand.NAV_LAND]
    [error] = hold
    assert "superseded" in str(error)


async def test_a_command_sent_during_a_broadcast_supersedes_its_retry(autojump_clock):
    # Land goes out while the broadcast Hold still waits for acknowledgments;
    # the drone was silent, but Hold must not be sent to it after the Land
    driver, uav, sent = make_driver()
    hold = []

    async with trio.open_nursery() as nursery:
        nursery.start_soon(
            outcome, driver.send_hover_signal([uav], transport=BROADCAST), hold
        )
        await trio.sleep(driver.broadcast_ack_timeout / 2)
        assert await driver.send_landing_signal([uav])[uav] is None

    [results] = hold
    with pytest.raises(RuntimeError, match="superseded"):
        await results[uav]
    assert [cmd for _, cmd in sent] == [MAVCommand.DO_SET_MODE, MAVCommand.NAV_LAND]
