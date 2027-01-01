"""Anchor sleep and wake via X-RTLS-SLEEP.

The anchor refuses a request it would not act on now (PARAM_ACK_FAILED) and
otherwise takes it as a request; its ``powerState`` then shows the
transition (rtls-link-zephyr docs/reference/anchor-power-path.md). The server
returns on acknowledgement. A wake can also be confirmed by an observed
transition to operating if the acknowledgement was lost.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import trio
from rtlslink.protocol import RtlsDevice

if TYPE_CHECKING:
    from .extension import RtlsExtension

__all__ = (
    "lacks_param",
    "set_anchor_sleep",
    "sleep_error",
)

SLEEP_PARAM = "SLEEP"

# A sleeping station can miss a unicast wake. Space retries beyond the
# roughly one-second listen interval, within one overall write deadline.
WAKE_RETRY_INTERVAL = 1.5
WAKE_TIMEOUT = 15.0
WAKE_REPORT_GRACE = 3.0
SLEEP_TIMEOUT = 5.0

#: MAV_PARAM_EXT_ACK FAILED: how the firmware refuses a SLEEP write
PARAM_ACK_FAILED = 2


def sleep_error(requested: bool, detail: str) -> dict[str, Any]:
    """Uniform per-device error entry for an X-RTLS-SLEEP result."""
    return {
        "requested": requested,
        "accepted": False,
        "sleeping": None,
        "detail": detail,
    }


def lacks_param(device: RtlsDevice, name: str) -> bool:
    """Whether a device's count-complete parameter snapshot proves it has
    no parameter ``name`` (an incomplete one proves nothing)."""
    return (
        device.param_count is not None
        and len(device.params) >= device.param_count
        and name not in device.params
    )


async def set_anchor_sleep(
    ext: "RtlsExtension",
    system_id: int,
    sleeping: bool,
    *,
    timeout: float | None = None,
) -> dict[str, Any]:
    """Request anchor sleep or wake and report acceptance.

    An anchor reports its actual state through ``powerState``. Keep
    ``sleeping`` unset even when telemetry confirms a missed wake ACK.
    Raises KeyError for an unknown device or trio.TooSlowError when the
    request cannot be confirmed before its deadline."""
    device = ext._require_protocol().devices.get(system_id)
    if device is None:
        raise KeyError(system_id)
    if lacks_param(device, SLEEP_PARAM):
        return sleep_error(
            sleeping, "the anchor has no sleep mode (no SLEEP parameter)"
        )
    if sleeping:
        ack = await ext.set_param(
            system_id,
            SLEEP_PARAM,
            1,
            "uint8",
            timeout=SLEEP_TIMEOUT if timeout is None else timeout,
        )
    else:
        ack = await _wake(ext, device, timeout)
        if ack is None:
            return {
                "requested": False,
                "accepted": True,
                "sleeping": None,
                "detail": "wake confirmed by operating state",
            }
    if ack["accepted"]:
        return {
            "requested": sleeping,
            "accepted": True,
            "sleeping": None,
            "detail": "sleep accepted" if sleeping else "wake accepted",
        }
    if ack["result"] != PARAM_ACK_FAILED:
        return sleep_error(sleeping, f"parameter write rejected (code {ack['result']})")
    return sleep_error(sleeping, _refusal(ext, system_id, sleeping))


async def _wake(
    ext: "RtlsExtension", device: RtlsDevice, timeout: float | None
) -> dict[str, Any] | None:
    """Return the write acknowledgement, or None for a wake proven by telemetry."""
    system_id = device.system_id
    before = ext._power_state(system_id)
    started = trio.current_time()
    limit = WAKE_TIMEOUT if timeout is None else min(timeout, WAKE_TIMEOUT)
    try:
        ack = await ext.set_param(
            system_id,
            SLEEP_PARAM,
            0,
            "uint8",
            timeout=limit,
            exact=True,
            resend_after=WAKE_RETRY_INTERVAL,
        )
    except trio.TooSlowError:
        ack = None

    # An anchor refuses a duplicate start. After a lost ACK, its reply can
    # beat the first power report after reboot. Never retry a refusal.
    if (
        before in ("asleep", "standby")
        and trio.current_time() - started >= WAKE_RETRY_INTERVAL
        and (ack is None or ack["result"] == PARAM_ACK_FAILED)
    ):
        # No more writes. Allow a few health periods for a reboot, without
        # extending an explicit deadline supplied by the caller.
        deadline = trio.current_time() + WAKE_REPORT_GRACE
        if timeout is not None:
            deadline = min(deadline, started + timeout)
        with ext._subscribed_events() as events:
            with trio.move_on_at(deadline):
                while ext._power_state(system_id) != "operating":
                    await events.receive()
        current = ext._require_protocol().devices.get(system_id)
        if (
            current is not None
            and current.address == device.address
            and ext._power_state(system_id) == "operating"
        ):
            return None
    if ack is None:
        raise trio.TooSlowError
    return ack


def _refusal(ext: "RtlsExtension", system_id: int, sleeping: bool) -> str:
    """Why an anchor refused a sleep/wake request, from its fresh stats. The
    ack carries no reason: the pack is named only when it can be the reason,
    a wake of an anchor running from it with a low or missing voltage."""
    stats = ext._fresh_stats(system_id) or {}
    state = stats.get("powerState")
    if state == "off":
        return "refused: the anchor is off; only its button starts it again"
    voltage = stats.get("batteryVoltage")
    pack_low = voltage is None or stats.get("lowBattery") or stats.get("batteryWarning")
    if (
        not sleeping
        and state in ("asleep", "standby")
        and stats.get("powerInput") == "battery"
        and pack_low
    ):
        return (
            "wake refused by the anchor: its pack is low or has no fresh voltage reading"
            + (f" (last {voltage:.2f} V)" if voltage is not None else "")
        )
    action = "sleep" if sleeping else "wake"
    return f"{action} refused by the anchor" + (
        f" in its {state} state" if state else ""
    )
