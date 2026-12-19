"""Verify the ranging links each anchor can actually measure.

Each round's responders report the range to that round's initiator. Even
A0 is a responder in the other rounds. A positive aggregate rate cannot
show that every initiator is heard.
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any, Optional

from rtlslink import role_from_params

if TYPE_CHECKING:
    from rtlslink import RtlsDevice

    from .extension import RtlsExtension


SECONDARIES = ("UWB_INIT2_MAC", "UWB_INIT3_MAC", "UWB_INIT4_MAC")
_PARAMS = ("UWB_ROLE", "UWB_MAC", "UWB_AN0_MAC", "UWB_AN_COUNT", *SECONDARIES)
# The firmware publishes one complete generation per second.
_MAX_AGE = 3.0


def link_timeout(ext: "RtlsExtension", ids: list[int], timeout: float) -> float:
    """Allow a secondary initiator to rejoin after a session change.
    On the bench a missed round could take over 20 seconds to clear."""
    from .extension import _decoded_device_params

    devices = ext._require_protocol().devices
    for sid in ids:
        if sid in devices and _decoded_device_params(devices[sid], SECONDARIES).get(
            "UWB_INIT2_MAC"
        ):
            return max(timeout, 25.0)
    return timeout


def _initiators(
    device: "RtlsDevice", params: dict[str, Any], primary: Optional[int]
) -> tuple[int, ...] | None:
    """Zeroes may only trail the list. Never interpret a partial parameter
    dump as a cell with fewer leaders. A complete legacy dump can lack all
    three secondary parameters."""
    first = params.get("UWB_AN0_MAC", primary)
    if not first or not params.get("UWB_MAC") or (primary and first != primary):
        return None
    if not all(key in params for key in SECONDARIES):
        complete = (
            device.param_count is not None and len(device.params) >= device.param_count
        )
        if not complete or any(key in params for key in SECONDARIES):
            return None
        # A legacy device with no anchor table has no configured links.
        return (first,) if "UWB_AN_COUNT" in params else ()
    if not params.get("UWB_AN_COUNT"):
        return None
    leaders = [first, *(params[key] for key in SECONDARIES)]
    while leaders[-1] == 0:
        leaders.pop()
    if 0 in leaders or len(set(leaders)) != len(leaders):
        return None
    return tuple(leaders)


def link_problems(
    ext: "RtlsExtension", names: dict[int, str], *, after: Optional[float] = None
) -> dict[int, str]:
    """Problems by reporting anchor, using only live parameters and the
    latest complete summary per anchor. A survey checks its participants
    only, and requires evidence received after the transition.
    """
    from .extension import _decoded_device_params

    devices = ext._protocol.devices if ext._protocol else {}
    params = {
        sid: _decoded_device_params(devices[sid], _PARAMS)
        for sid in names
        if sid in devices
    }
    missing = {
        sid: f"{name} is offline" for sid, name in names.items() if sid not in params
    }
    if missing:
        return missing
    primary_ids = [
        sid for sid, p in params.items() if role_from_params(p) == "anchor-initiator"
    ]
    if len(primary_ids) > 1:
        return {
            sid: f"{names[sid]} is one of several A0 anchors" for sid in primary_ids
        }
    primary_id = primary_ids[0] if primary_ids else None
    primary = params[primary_id].get("UWB_MAC") if primary_id is not None else None
    by_mac = {p["UWB_MAC"]: names[sid] for sid, p in params.items() if "UWB_MAC" in p}
    if len(by_mac) != len(params):
        return {
            sid: f"{name} needs a unique anchor address" for sid, name in names.items()
        }
    problems = {}
    now = time.monotonic()
    schedules = {
        sid: _initiators(devices[sid], p, primary) for sid, p in params.items()
    }
    reference = schedules[primary_id] if primary_id is not None else None
    for sid, p in params.items():
        name = names[sid]
        leaders = schedules[sid]
        # A survey can still measure and confirm the participating A0
        # when the stored reference is unreadable. Fleet preflight must
        # also know which primary this anchor is configured to follow.
        if leaders is None or (
            after is None and "UWB_AN_COUNT" in p and "UWB_AN0_MAC" not in p
        ):
            problems[sid] = f"{name} has an invalid or incomplete initiator list"
            continue
        if reference is None:
            reference = leaders
        if leaders != reference:
            problems[sid] = f"{name} has inconsistent initiators"
            continue
        rows = ext._twr_summary.get(sid, {})
        unheard = []
        for peer in leaders:
            if peer == p["UWB_MAC"] or (after is not None and peer not in by_mac):
                continue
            row = rows.get(peer)
            if (
                not row
                or row[1] <= 0
                or now - row[2] > _MAX_AGE
                or (after is not None and row[2] <= after)
            ):
                unheard.append(by_mac.get(peer, f"0x{peer:04x}"))
        if unheard:
            problems[sid] = f"{name} has no fresh range to {', '.join(unheard)}"
    return problems
