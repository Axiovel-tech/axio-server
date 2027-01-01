"""A newer flight command to a drone cancels the retries of the older one, so
an unacknowledged Hold cannot put a drone back into BRAKE after a Land."""

from functools import partial
from types import SimpleNamespace

import pytest
import trio
import trio.testing

from flockwave.server.ext.mavlink.autopilots import ArduPilot
from flockwave.server.ext.mavlink.driver import MAVLinkDriver, MAVLinkUAV
from flockwave.server.ext.mavlink.enums import ConnectionState, MAVCommand, MAVResult
from flockwave.server.ext.mavlink.errors import UnknownFlightModeError
from flockwave.server.model.transport import TransportOptions

BROADCAST = TransportOptions.from_json({"broadcast": True})


@pytest.fixture
def autojump_clock():
    return trio.testing.MockClock(autojump_threshold=0)


def make_driver(silent=MAVCommand.DO_SET_MODE):
    """A driver with one connected ArduCopter that never acknowledges the
    `silent` command and acknowledges anything else at once, and silence after
    every broadcast."""
    driver = MAVLinkDriver()
    driver.log = SimpleNamespace(warning=lambda message: None)  # type: ignore[assignment]
    uav = MAVLinkUAV("1", driver=driver)
    uav._autopilot = ArduPilot()
    uav._connection_state = ConnectionState.CONNECTED
    sent = []

    async def send_packet(spec, target, wait_for_response=None, channel=None):
        command = spec[1]["command"]
        sent.append((trio.current_time(), command))
        if command == silent:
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

    assert {cmd for at, cmd in sent if at < landed_at} == {MAVCommand.DO_SET_MODE}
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


async def disarm(driver, uav, **kwds):
    await driver.send_motor_start_stop_signal([uav], start=False, **kwds)[uav]


async def disarm_by_broadcast(driver, uav):
    results = await driver.send_motor_start_stop_signal(
        [uav], start=False, transport=BROADCAST
    )
    await results[uav]


async def set_mistyped_mode(driver, uav):
    with pytest.raises(UnknownFlightModeError):
        await driver.handle_command_mode(uav, "brke")


@pytest.mark.parametrize("command", [disarm, disarm_by_broadcast, set_mistyped_mode])
async def test_a_command_that_a_flying_drone_ignores_keeps_the_earlier_retries(
    command, autojump_clock
):
    driver, uav, sent = make_driver()
    hold = []

    async with trio.open_nursery() as nursery:
        nursery.start_soon(outcome, driver.send_hover_signal([uav])[uav], hold)
        await trio.sleep(3)
        await command(driver, uav)
        done_at = trio.current_time()
        await trio.sleep(3)
        assert not hold
        nursery.cancel_scope.cancel()

    assert any(at > done_at and cmd == MAVCommand.DO_SET_MODE for at, cmd in sent)


async def test_a_forced_disarm_cancels_the_earlier_retries(autojump_clock):
    driver, uav, sent = make_driver()
    hold = []

    async with trio.open_nursery() as nursery:
        nursery.start_soon(outcome, driver.send_hover_signal([uav])[uav], hold)
        await trio.sleep(3)
        await disarm(driver, uav, force=True)

    [error] = hold
    assert "superseded" in str(error)


@pytest.mark.parametrize("start_again", [False, True])
async def test_arm_and_disarm_cancel_the_retries_of_each_other(
    start_again, autojump_clock
):
    driver, uav, sent = make_driver(silent=MAVCommand.COMPONENT_ARM_DISARM)
    first, second = [], []

    async with trio.open_nursery() as nursery:
        for start, into in ((not start_again, first), (start_again, second)):
            nursery.start_soon(
                outcome,
                driver.send_motor_start_stop_signal([uav], start=start)[uav],
                into,
            )
            await trio.sleep(3)
        assert not second
        nursery.cancel_scope.cancel()

    [error] = first
    assert "superseded" in str(error)


async def test_the_retry_of_a_broadcast_does_not_cancel_a_newer_command(autojump_clock):
    # Disarm goes out while the broadcast Land still waits for acknowledgments;
    # sending the Land again to the silent drone is not a newer command
    driver, uav, sent = make_driver(silent=MAVCommand.COMPONENT_ARM_DISARM)
    land, disarmed = [], []

    async with trio.open_nursery() as nursery:
        nursery.start_soon(
            outcome, driver.send_landing_signal([uav], transport=BROADCAST), land
        )
        await trio.sleep(driver.broadcast_ack_timeout / 2)
        nursery.start_soon(outcome, disarm(driver, uav), disarmed)
        await trio.sleep(driver.broadcast_ack_timeout)
        [results] = land
        await results[uav]
        landed_at = trio.current_time()
        await trio.sleep(3)
        assert not disarmed
        nursery.cancel_scope.cancel()

    assert [cmd for _, cmd in sent].count(MAVCommand.NAV_LAND) == 2
    assert any(
        at > landed_at and cmd == MAVCommand.COMPONENT_ARM_DISARM for at, cmd in sent
    )


# The older command stays in force if the newer one cannot take its place


class Drone:
    """A driver and its only drone, whose answer to each command can be set:
    `None` for silence, which is the answer to every other command."""

    def __init__(self, answers):
        self.driver, self.uav, _ = make_driver()
        self.answers = answers
        self.sent = []
        self.driver.send_packet = self._send_packet
        self.driver.broadcast_packet_and_collect_replies = self._collect

    def _answer(self, spec):
        command = spec[1]["command"]
        self.sent.append((trio.current_time(), command))
        result = self.answers.get(command)
        return result and SimpleNamespace(command=command, result=result)

    async def _send_packet(self, spec, target, wait_for_response=None, channel=None):
        return self._answer(spec) or await trio.sleep_forever()

    async def _collect(self, spec, uavs, reply, *, timeout, channel=None):
        answer = self._answer(spec)
        if answer:
            return dict.fromkeys(uavs, answer)
        await trio.sleep(timeout)
        return {}

    def sent_since(self, time):
        return [command for at, command in self.sent if at > time]

    async def run(self, send, into, **kwds):
        """Sends a command to the drone and waits for its result."""
        results = send([self.uav], **kwds)
        if not isinstance(results, dict):
            results = await results
        result = results[self.uav]
        if isinstance(result, Exception):
            into.append(result)
        else:
            await outcome(result, into) if result is not None else into.append(None)


DENIED = MAVResult.DENIED


@pytest.mark.parametrize("transport", [None, BROADCAST])
@pytest.mark.parametrize("newer", ["hover", "return_to_home"])
async def test_land_is_still_sent_after_the_drone_refused_a_newer_command(
    transport, newer, autojump_clock
):
    drone = Drone(
        {MAVCommand.DO_SET_MODE: DENIED, MAVCommand.NAV_RETURN_TO_LAUNCH: DENIED}
    )
    send_newer = getattr(drone.driver, f"send_{newer}_signal")
    land, refused = [], []

    async with trio.open_nursery() as nursery:
        nursery.start_soon(drone.run, drone.driver.send_landing_signal, land)
        await trio.sleep(3)
        await drone.run(send_newer, refused, transport=transport)
        refused_at = trio.current_time()
        await trio.sleep(5)
        assert not land
        nursery.cancel_scope.cancel()

    assert isinstance(refused[0], RuntimeError)
    assert MAVCommand.NAV_LAND in drone.sent_since(refused_at)


async def test_the_latest_command_that_was_not_refused_is_sent_again(autojump_clock):
    # Hold replaces Land for good: the refusal of Return brings back the Hold
    drone = Drone({MAVCommand.NAV_RETURN_TO_LAUNCH: DENIED})
    driver = drone.driver

    async with trio.open_nursery() as nursery:
        nursery.start_soon(drone.run, driver.send_landing_signal, [])
        await trio.sleep(3)
        nursery.start_soon(drone.run, driver.send_hover_signal, [])
        await trio.sleep(3)
        await drone.run(driver.send_return_to_home_signal, [])
        refused_at = trio.current_time()
        await trio.sleep(9)
        nursery.cancel_scope.cancel()

    assert set(drone.sent_since(refused_at)) == {MAVCommand.DO_SET_MODE}


async def test_a_superseded_stop_is_not_sent_again(autojump_clock):
    drone = Drone({MAVCommand.DO_SET_MODE: DENIED})
    stop, hold = [], []

    async with trio.open_nursery() as nursery:
        nursery.start_soon(drone.run, drone.driver.send_shutdown_signal, stop)
        await trio.sleep(3)
        await drone.run(drone.driver.send_hover_signal, hold)
        refused_at = trio.current_time()

    assert "superseded" in str(stop[0])
    assert drone.sent_since(refused_at) == []


@pytest.mark.parametrize("older", ["landing", "hover"])
async def test_land_all_replaces_what_is_sent_to_a_drone_out_of_reach(
    older, autojump_clock
):
    drone = Drone({})
    send_older = getattr(drone.driver, f"send_{older}_signal")
    first, second = [], []

    async with trio.open_nursery() as nursery:
        nursery.start_soon(drone.run, partial(send_older, transport=BROADCAST), first)
        await trio.sleep(5)
        drone.uav._connection_state = ConnectionState.DISCONNECTED
        await trio.sleep(1)
        nursery.start_soon(
            partial(
                drone.run,
                drone.driver.send_landing_signal,
                second,
                transport=BROADCAST,
            )
        )
        land_all_at = trio.current_time()
        await trio.sleep(9)
        assert not second
        nursery.cancel_scope.cancel()

    assert set(drone.sent_since(land_all_at)) == {MAVCommand.NAV_LAND}
    assert len(drone.sent_since(land_all_at + 1)) > 2


async def test_arm_all_is_not_sent_again_to_a_drone_out_of_reach(autojump_clock):
    drone = Drone({})
    arm = []

    async with trio.open_nursery() as nursery:
        nursery.start_soon(drone.run, drone.driver.send_landing_signal, [])
        await trio.sleep(5)
        drone.uav._connection_state = ConnectionState.DISCONNECTED
        await drone.run(
            partial(drone.driver.send_motor_start_stop_signal, start=True),
            arm,
            transport=BROADCAST,
        )
        armed_at = trio.current_time()
        await trio.sleep(5)
        nursery.cancel_scope.cancel()

    assert "not connected" in str(arm[0])
    assert set(drone.sent_since(armed_at)) == {MAVCommand.NAV_LAND}
