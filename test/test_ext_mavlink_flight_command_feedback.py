"""What the operator learns about Hold, Land and Return to home.

- An accepted command is confirmed from the drone's heartbeat: if an armed
  drone does not show the mode the command selects, the command fails and
  names the mode the drone is in (a Hold that seemed to leave a drone in
  LOITER, 2026-12-16).
- A refused command carries the reason the drone gave in a STATUSTEXT
  ("Mode change to Brake failed: requires position").
- An armed drone whose position estimate is lost shows ``GPS_SIGNAL_LOST``.

The confirmation compares `time.monotonic()` timestamps, so these tests run in
real time with the timing constants shortened.
"""

from types import SimpleNamespace

import pytest
import trio
from flockwave.protocols.mavlink.introspection import import_dialect
from flockwave.spec.errors import FlockwaveErrorCode

import flockwave.server.ext.mavlink.driver as driver_module
from flockwave.server.ext.mavlink.autopilots import ArduPilot, ArduPilotWithSkybrush
from flockwave.server.ext.mavlink.driver import MAVLinkDriver, MAVLinkUAV
from flockwave.server.ext.mavlink.enums import (
    EKFStatusFlags,
    MAVCommand,
    MAVMessageType,
    MAVResult,
    MAVSeverity,
)
from flockwave.server.model.transport import TransportOptions

dialect = import_dialect("ardupilotmega")
LINK = dialect.MAVLink(None, srcSystem=7, srcComponent=1)
ARMED = dialect.MAV_MODE_FLAG_SAFETY_ARMED
CUSTOM_MODE = dialect.MAV_MODE_FLAG_CUSTOM_MODE_ENABLED

GUIDED, LOITER, RTL, LAND, BRAKE, SHOW = 4, 5, 6, 9, 17, 127
GOOD_POSITION = (
    EKFStatusFlags.ATTITUDE
    | EKFStatusFlags.POS_HORIZ_REL
    | EKFStatusFlags.POS_HORIZ_ABS
    | EKFStatusFlags.POS_VERT_ABS
)
BROADCAST = TransportOptions.from_json({"broadcast": True})
POSITION_LOST = FlockwaveErrorCode.GPS_SIGNAL_LOST.value


@pytest.fixture(autouse=True)
def fast_confirmation(monkeypatch):
    monkeypatch.setattr(driver_module, "FLIGHT_MODE_CONFIRMATION_TIMEOUT", 0.3)
    monkeypatch.setattr(driver_module, "FLIGHT_MODE_CONFIRMATION_SETTLE", 0.05)
    monkeypatch.setattr(driver_module, "FLIGHT_MODE_CONFIRMATION_GIVE_UP", 0.6)
    monkeypatch.setattr(driver_module, "REFUSAL_REASON_WAIT", 0.15)


def heartbeat(mode: int, *, armed: bool = True):
    message = dialect.MAVLink_heartbeat_message(
        type=dialect.MAV_TYPE_QUADROTOR,
        autopilot=dialect.MAV_AUTOPILOT_ARDUPILOTMEGA,
        base_mode=CUSTOM_MODE | (ARMED if armed else 0),
        custom_mode=mode,
        system_status=dialect.MAV_STATE_ACTIVE,
        mavlink_version=3,
    )
    message.pack(LINK)
    return message


def sys_status():
    message = dialect.MAVLink_sys_status_message(
        onboard_control_sensors_present=0,
        onboard_control_sensors_enabled=0,
        onboard_control_sensors_health=0,
        load=0,
        voltage_battery=7800,
        current_battery=-1,
        battery_remaining=-1,
        drop_rate_comm=0,
        errors_comm=0,
        errors_count1=0,
        errors_count2=0,
        errors_count3=0,
        errors_count4=0,
    )
    message.pack(LINK)
    return message


def ekf_status(flags: int = GOOD_POSITION, *, position_ratio: float = 0.1):
    message = dialect.MAVLink_ekf_status_report_message(
        flags=int(flags),
        velocity_variance=0,
        pos_horiz_variance=position_ratio,
        pos_vert_variance=0.1,
        compass_variance=0,
        terrain_alt_variance=0,
    )
    message.pack(LINK)
    return message


def make(
    *,
    ack: int = MAVResult.ACCEPTED,
    autopilot=ArduPilotWithSkybrush,
    mode: int = SHOW,
    armed: bool = True,
):
    """A driver with one drone that acknowledges every command with `ack`,
    and that last reported itself in `mode`."""
    driver = MAVLinkDriver()
    warnings = []
    driver.log = SimpleNamespace(  # type: ignore[assignment]
        warning=lambda message, **kwds: warnings.append(message)
    )
    driver.assume_data_streams_configured = True
    driver.run_in_background = lambda *args, **kwds: None  # type: ignore[assignment]
    uav = MAVLinkUAV("7", driver=driver)
    uav._autopilot = autopilot()
    uav.notify_updated = lambda: None  # type: ignore[assignment]
    uav._store_message(heartbeat(mode, armed=armed))
    sent = []

    async def send_packet(spec, target, wait_for_response=None, channel=None):
        sent.append(spec[1]["command"])
        return SimpleNamespace(command=spec[1]["command"], result=ack)

    async def collect(spec, uavs, reply, *, timeout, channel=None):
        sent.append(spec[1]["command"])
        return {uav: SimpleNamespace(command=spec[1]["command"], result=ack)}

    driver.send_packet = send_packet  # type: ignore[assignment]
    driver.broadcast_packet_and_collect_replies = collect  # type: ignore[assignment]
    return driver, uav, sent, warnings


async def keep_beating(uav: MAVLinkUAV, mode: list[int], *, armed: bool = True):
    """The drone's heartbeats, faster than the real 1 Hz; `mode[0]` is its
    current flight mode."""
    while True:
        await trio.sleep(0.02)
        uav._store_message(heartbeat(mode[0], armed=armed))


# S1: the flight mode is confirmed from the heartbeat


async def test_a_hold_the_drone_accepts_but_does_not_enter_names_its_mode():
    driver, uav, sent, _ = make(autopilot=ArduPilot, mode=LOITER)

    async with trio.open_nursery() as nursery:
        nursery.start_soon(keep_beating, uav, [LOITER])
        with pytest.raises(RuntimeError) as error:
            await driver.send_hover_signal([uav])[uav]
        nursery.cancel_scope.cancel()

    assert sent == [MAVCommand.DO_SET_MODE]
    assert "Hold position sent, but the drone is in LOITER, not GUIDED" in str(
        error.value
    )


async def test_a_hold_is_confirmed_when_the_heartbeat_shows_guided():
    driver, uav, _, _ = make()

    async with trio.open_nursery() as nursery:
        nursery.start_soon(keep_beating, uav, [GUIDED])
        assert await driver.send_hover_signal([uav])[uav] is None
        nursery.cancel_scope.cancel()


async def test_a_broadcast_land_accepted_by_a_drone_that_stays_in_the_show_fails():
    driver, uav, _, _ = make()

    async with trio.open_nursery() as nursery:
        nursery.start_soon(keep_beating, uav, [SHOW])
        results = await driver.send_landing_signal([uav], transport=BROADCAST)
        with pytest.raises(
            RuntimeError, match="Landing sent, but the drone is in SHOW"
        ):
            await results[uav]
        nursery.cancel_scope.cancel()


async def test_a_broadcast_return_to_home_is_confirmed_by_rtl():
    driver, uav, _, _ = make()

    async with trio.open_nursery() as nursery:
        nursery.start_soon(keep_beating, uav, [RTL])
        results = await driver.send_return_to_home_signal([uav], transport=BROADCAST)
        assert await results[uav] is None
        nursery.cancel_scope.cancel()


async def test_a_newer_command_supersedes_a_hold_being_confirmed():
    # Hold all, then Land: the hold must fail as superseded, not complain that
    # the drone is landing instead of braking
    driver, uav, _, _ = make()
    mode = [SHOW]
    hold = []

    async def confirm_hold(awaitable):
        try:
            hold.append(await awaitable)
        except Exception as ex:
            hold.append(ex)

    async with trio.open_nursery() as nursery:
        nursery.start_soon(keep_beating, uav, mode)
        results = await driver.send_hover_signal([uav], transport=BROADCAST)
        nursery.start_soon(confirm_hold, results[uav])
        await trio.sleep(0.05)
        mode[0] = LAND
        assert await driver.send_landing_signal([uav])[uav] is None
        await trio.sleep(0.4)
        nursery.cancel_scope.cancel()

    [error] = hold
    assert "superseded" in str(error)


async def test_a_disarmed_drone_is_not_confirmed():
    # On the ground the show firmware may switch back to its show mode
    driver, uav, _, _ = make(armed=False)

    results = await driver.send_landing_signal([uav], transport=BROADCAST)

    assert results[uav] is None


async def test_without_a_new_heartbeat_the_acknowledgment_stands():
    driver, uav, _, warnings = make()

    assert await driver.send_landing_signal([uav])[uav] is None
    [warning] = warnings
    assert "no heartbeat" in warning


# S2: the reason of a refusal


async def test_a_refused_return_to_home_carries_the_drones_reason():
    driver, uav, _, _ = make(ack=MAVResult.FAILED)
    uav.notify_status_text("an older warning", MAVSeverity.WARNING)

    async def explain():
        await trio.sleep(0.05)
        uav.notify_status_text("Mode change to RTL failed: requires position", 4)

    async with trio.open_nursery() as nursery:
        nursery.start_soon(explain)
        with pytest.raises(RuntimeError) as error:
            await driver.send_return_to_home_signal([uav])[uav]

    assert str(error.value) == (
        "Return to home command failed (Mode change to RTL failed: requires position)"
    )


async def test_a_broadcast_hold_refused_without_position_says_why():
    driver, uav, _, _ = make(ack=MAVResult.FAILED)

    results = await driver.send_hover_signal([uav], transport=BROADCAST)
    uav.notify_status_text("Mode change to Brake failed: requires position", 4)

    with pytest.raises(RuntimeError) as error:
        await results[uav]
    assert "refused the hold position command (FAILED)" in str(error.value)
    assert "Brake failed: requires position" in str(error.value)


async def test_a_reason_sent_in_chunks_is_joined():
    driver, uav, _, _ = make(ack=MAVResult.FAILED)
    first = "Mode change to Brake failed: GCS entry disabled (F"
    assert len(first) == 50

    async def explain():
        await trio.sleep(0.05)
        uav.notify_status_text(first, 4, chunk_id=7, chunk_seq=0)
        await trio.sleep(0.05)
        uav.notify_status_text("LTMODE_GCSBLOCK)", 4, chunk_id=7, chunk_seq=1)

    async with trio.open_nursery() as nursery:
        nursery.start_soon(explain)
        with pytest.raises(RuntimeError) as error:
            await driver.send_return_to_home_signal([uav])[uav]

    assert str(error.value).endswith(
        "(Mode change to Brake failed: GCS entry disabled (FLTMODE_GCSBLOCK))"
    )


async def test_chunks_of_another_text_are_not_joined():
    _, uav, _, _ = make()
    uav.notify_status_text("x" * 50, 4, chunk_id=7, chunk_seq=0)
    uav.notify_status_text("tail of text 8", 4, chunk_id=8, chunk_seq=1)

    assert uav._last_warning_text_since(0) == "tail of text 8"


async def test_a_refusal_without_a_reason_keeps_its_message():
    driver, uav, _, _ = make(ack=MAVResult.FAILED)
    uav.notify_status_text("Informational only", MAVSeverity.INFO)

    with pytest.raises(RuntimeError) as error:
        await driver.send_landing_signal([uav])[uav]
    assert str(error.value) == "Landing command failed"


# S3: a lost position raises GPS_SIGNAL_LOST while armed


def receive(uav: MAVLinkUAV, *, armed: bool = True, **ekf) -> set[int]:
    uav.handle_message_sys_status(sys_status())
    uav.handle_message_heartbeat(heartbeat(SHOW, armed=armed))
    uav.handle_message_ekf_status_report(ekf_status(**ekf))
    return set(uav.status.errors)


@pytest.mark.parametrize(
    "flags",
    [
        GOOD_POSITION & ~EKFStatusFlags.POS_HORIZ_ABS,
        GOOD_POSITION & ~EKFStatusFlags.POS_VERT_ABS,
        GOOD_POSITION | EKFStatusFlags.CONST_POS_MODE,
    ],
)
def test_an_ekf_without_absolute_position_raises_position_lost(flags):
    _, uav, _, _ = make()

    assert POSITION_LOST not in receive(uav)
    assert POSITION_LOST in receive(uav, flags=flags)
    assert POSITION_LOST not in receive(uav)


def test_rejected_fixes_raise_position_lost_after_two_reports():
    _, uav, _, _ = make()

    assert POSITION_LOST not in receive(uav, position_ratio=1.4)
    assert POSITION_LOST in receive(uav, position_ratio=1.4)
    assert POSITION_LOST not in receive(uav, position_ratio=0.3)


def test_a_disarmed_drone_has_no_position_error():
    _, uav, _, _ = make(armed=False)

    assert POSITION_LOST not in receive(uav, armed=False, flags=0)


@pytest.mark.parametrize(
    "text",
    [
        # the texts AVCopter's position_loss_check() sends
        "Position lost 1090ms: landing",
        "Position rejected 1000ms: landing",
    ],
)
def test_a_position_loss_landing_keeps_the_error_until_disarm(text):
    _, uav, _, _ = make()
    receive(uav)

    uav.notify_status_text(text, MAVSeverity.CRITICAL)

    assert POSITION_LOST in receive(uav)  # the EKF itself still looks fine
    assert POSITION_LOST not in receive(uav, armed=False)
    assert POSITION_LOST not in receive(uav)


def test_a_stale_ekf_report_says_nothing():
    _, uav, _, _ = make()
    receive(uav, flags=0)
    uav._last_messages[MAVMessageType.EKF_STATUS_REPORT].timestamp -= 10

    uav.handle_message_heartbeat(heartbeat(SHOW))

    assert POSITION_LOST not in set(uav.status.errors)


async def test_the_server_asks_for_ekf_status_reports():
    driver, uav, _, _ = make()
    driver.assume_data_streams_configured = False
    background = []
    driver.run_in_background = lambda fn, *args: background.append(fn)  # type: ignore[assignment]
    commands = []

    async def send_command_long(target, command, param1=0, param2=0, **kwds):
        commands.append((command, param1, param2))
        return True

    driver.send_command_long = send_command_long  # type: ignore[assignment]

    uav.handle_message_heartbeat(heartbeat(SHOW))
    uav.handle_message_heartbeat(heartbeat(SHOW))  # asks only once

    requests = [fn for fn in background if fn == uav._request_ekf_status_reports]
    assert len(requests) == 1
    await requests[0]()
    assert commands == [
        (MAVCommand.SET_MESSAGE_INTERVAL, MAVMessageType.EKF_STATUS_REPORT, 1e6)
    ]
