"""Hold stops ArduPilot drones with BRAKE, then puts each one in GUIDED, which
keeps its place better. GUIDED alone, which ArduPilot ignores if the drone is
already in it, would not stop a drone on its way to a "fly to" target."""

from types import SimpleNamespace

import pytest
import trio
import trio.testing

from flockwave.server.ext.mavlink.autopilots import ArduPilotWithSkybrush
from flockwave.server.ext.mavlink.driver import MAVLinkDriver, MAVLinkUAV
from flockwave.server.ext.mavlink.enums import ConnectionState, MAVCommand, MAVResult
from flockwave.server.model.transport import TransportOptions

GUIDED, BRAKE, LAND = 4, 17, "land"
BROADCAST = TransportOptions.from_json({"broadcast": True})


@pytest.fixture
def autojump_clock():
    return trio.testing.MockClock(autojump_threshold=0)


def make(*ids, silent=(), refused=(), missed_broadcast=()):
    """A driver with connected drones that acknowledge every command, except the
    commands in `silent` and `refused`, and the broadcasts that a drone missed."""
    driver = MAVLinkDriver()
    driver.log = SimpleNamespace(warning=lambda message: None)  # type: ignore[assignment]
    sent, broadcasts = [], []

    def what(spec):
        command = spec[1]["command"]
        return LAND if command == MAVCommand.NAV_LAND else int(spec[1]["param2"])

    def ack(spec):
        result = MAVResult.FAILED if what(spec) in refused else MAVResult.ACCEPTED
        return SimpleNamespace(command=spec[1]["command"], result=result)

    async def send_packet(spec, target, wait_for_response=None, channel=None):
        sent.append((target.id, what(spec)))
        if what(spec) in silent:
            await trio.sleep_forever()
        return ack(spec)

    async def collect(spec, uavs, reply, *, timeout, channel=None):
        broadcasts.append(what(spec))
        heard = [uav for uav in uavs if uav.id not in missed_broadcast]
        if len(heard) < len(uavs):
            await trio.sleep(timeout)
        return {uav: ack(spec) for uav in heard}

    driver.send_packet = send_packet  # type: ignore[assignment]
    driver.broadcast_packet_and_collect_replies = collect  # type: ignore[assignment]

    uavs = []
    for id in ids:
        uav = MAVLinkUAV(id, driver=driver)
        uav._autopilot = ArduPilotWithSkybrush()
        uav._connection_state = ConnectionState.CONNECTED
        uavs.append(uav)
    return driver, uavs, sent, broadcasts


async def hold(driver, uav, transport, into: list) -> None:
    results = driver.send_hover_signal([uav], transport=transport)
    results = results if transport is None else await results
    try:
        into.append(await results[uav])
    except RuntimeError as ex:
        into.append(str(ex))


async def test_hold_stops_a_drone_with_brake_and_keeps_it_with_guided():
    driver, [uav], sent, _ = make("7")
    assert await driver.send_hover_signal([uav])[uav] is None
    assert sent == [("7", BRAKE), ("7", GUIDED)]


async def test_broadcast_hold_broadcasts_brake_then_sends_guided_to_each_drone():
    driver, [a, b], sent, broadcasts = make("7", "8")
    results = await driver.send_hover_signal([a, b], transport=BROADCAST)
    assert await results[a] is None
    assert await results[b] is None
    assert broadcasts == [BRAKE]
    assert sent == [("7", GUIDED), ("8", GUIDED)]


async def test_a_drone_that_missed_the_broadcast_is_not_put_in_guided_before_brake(
    autojump_clock,
):
    driver, [a, b], sent, broadcasts = make("7", "8", missed_broadcast=["8"])
    results = await driver.send_hover_signal([a, b], transport=BROADCAST)
    assert await results[b] is None
    assert await results[a] is None
    assert broadcasts == [BRAKE]
    assert sent == [("8", BRAKE), ("8", GUIDED), ("7", GUIDED)]


@pytest.mark.parametrize("transport", [None, BROADCAST])
async def test_land_cancels_the_guided_that_follows_brake(transport, autojump_clock):
    driver, [uav], sent, _ = make("7", silent=[GUIDED])
    outcome = []

    async with trio.open_nursery() as nursery:
        nursery.start_soon(hold, driver, uav, transport, outcome)
        await trio.sleep(3)
        assert await driver.send_landing_signal([uav])[uav] is None
        await trio.sleep(30)

    assert sent.count(("7", GUIDED)) > 1
    assert sent[-1] == ("7", LAND)
    [error] = outcome
    assert "superseded" in error


@pytest.mark.parametrize("transport", [None, BROADCAST])
async def test_hold_goes_on_to_guided_after_the_drone_refused_a_land(
    transport, autojump_clock
):
    silent = [GUIDED]
    driver, [uav], sent, _ = make("7", silent=silent, refused=[LAND])
    outcome = []

    async with trio.open_nursery() as nursery:
        nursery.start_soon(hold, driver, uav, transport, outcome)
        await trio.sleep(3)
        with pytest.raises(RuntimeError):
            await driver.send_landing_signal([uav])[uav]
        silent.clear()

    assert sent[-1] == ("7", GUIDED)
    assert outcome == [None]


@pytest.mark.parametrize("transport", [None, BROADCAST])
async def test_hold_fails_if_the_drone_refuses_guided(transport):
    driver, [uav], _, _ = make("7", refused=[GUIDED])
    outcome = []
    await hold(driver, uav, transport, outcome)
    assert outcome == ["UAV rejected flight mode 4"]
