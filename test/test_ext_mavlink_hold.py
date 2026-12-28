from types import SimpleNamespace

from flockwave.server.ext.mavlink.driver import MAVLinkDriver
from flockwave.server.ext.mavlink.enums import MAVCommand

ARDUCOPTER_BRAKE = 17


async def test_hold_broadcast_sets_brake():
    calls = []

    async def broadcast(uavs, command, **kwargs):
        calls.append((command, kwargs))
        return {}

    driver = SimpleNamespace(
        broadcast_command_long=broadcast,
        _results_of_broadcast=lambda uavs, acks, name, retry: {},
        _send_hover_signal_single=lambda uav, *, transport=None: None,
    )
    await MAVLinkDriver._send_hover_signal_broadcast(driver, [])  # type: ignore[arg-type]

    [(command, kwargs)] = calls
    assert command == MAVCommand.DO_SET_MODE
    assert kwargs["param2"] == float(ARDUCOPTER_BRAKE)


async def test_hold_single_sets_brake():
    modes = []

    async def set_mode(mode, *, channel=None):
        modes.append(mode)

    uav = SimpleNamespace(set_mode=set_mode)
    await MAVLinkDriver._send_hover_signal_single(None, uav)  # type: ignore[arg-type]

    assert modes == ["brake"]
