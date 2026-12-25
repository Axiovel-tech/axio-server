from flockwave.server.ext.mavlink.driver import MAVLinkDriver
from flockwave.server.ext.mavlink.enums import MAVCommand

ARDUCOPTER_BRAKE = 17


async def test_hold_broadcast_sets_brake():
    calls = []

    async def broadcast(uavs, command, **kwargs):
        calls.append((command, kwargs))
        return {}

    driver = MAVLinkDriver()
    driver.broadcast_command_long = broadcast  # type: ignore[method-assign]
    await driver._send_hover_signal_broadcast([])

    [(command, kwargs)] = calls
    assert command == MAVCommand.DO_SET_MODE
    assert kwargs["param2"] == float(ARDUCOPTER_BRAKE)


async def test_hold_single_sets_brake():
    modes = []

    async def set_mode(mode, *, channel=None):
        modes.append(mode)

    class UAV:
        pass

    uav = UAV()
    uav.set_mode = set_mode  # type: ignore[attr-defined]
    await MAVLinkDriver()._send_hover_signal_single(uav)  # type: ignore[arg-type]

    assert modes == ["brake"]
