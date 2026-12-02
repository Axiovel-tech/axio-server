"""The cell's initiators as the firmware names them, and their apply.

The one module that knows the firmware contract (AxioStack
``contracts/rtls-client-api.md``, "Initiators"): A is A0, the anchor in row
0 of the table; B is ``UWB_INIT2_MAC`` on every anchor, 0 for none; each
anchor stores its surveyed range to B as ``UWB_REF2_MM``. The block holds
one round per initiator, so a cell with B runs twice the preset's block.
A survey commit applies the choice: the tags' block first, then on the
anchors the block and B in the order that keeps the rounds inside the
block, then each anchor's reference to B.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Optional

import trio

if TYPE_CHECKING:
    from .anchor_lock import AnchorView, LockWarning
    from .extension import RtlsExtension
    from .survey_fit import DirectedRange
    from .survey_group import Anchor

__all__ = (
    "INIT2_PARAM",
    "InitiatorPlan",
    "REF2_PARAM",
    "apply_initiators",
    "cell_initiator2",
    "initiator_lock_warnings",
    "per_round",
    "plan_initiators",
    "rounds_of",
    "supports_initiator2",
)

INIT2_PARAM = "UWB_INIT2_MAC"
REF2_PARAM = "UWB_REF2_MM"
BLOCK_PARAM = "UWB_BLOCK_MS"
_TYPES = {BLOCK_PARAM: "uint16", INIT2_PARAM: "uint16", REF2_PARAM: "uint32"}

#: RSTU per millisecond: a round of ``UWB_SLOTS_RR`` slots of
#: ``UWB_SLOT_RSTU`` fits so many times in a block of ``UWB_BLOCK_MS``
_RSTU_PER_MS = 1200


def _params(ext: "RtlsExtension", system_id: int) -> dict[str, Any]:
    from .extension import _decoded_device_params

    device = ext._require_protocol().devices.get(system_id)
    return {} if device is None else _decoded_device_params(device)


def rounds_of(params: Mapping[str, Any]) -> int:
    """How many initiators an anchor's parameters name: 2 with B, else 1."""
    return 2 if int(params.get(INIT2_PARAM) or 0) else 1


def per_round(params: Mapping[str, Any]) -> dict[str, Any]:
    """An anchor's parameters with the block of one round, which is what a
    rate preset names."""
    block = params.get(BLOCK_PARAM)
    if block is None:
        return dict(params)
    return {**params, BLOCK_PARAM: int(block) // rounds_of(params)}


def spare_rounds(params: Mapping[str, Any]) -> int:
    """How many more rounds A0's block holds than it has initiators."""
    try:
        block = int(params[BLOCK_PARAM])
        rounds = (block * _RSTU_PER_MS) // (
            int(params["UWB_SLOTS_RR"]) * int(params["UWB_SLOT_RSTU"])
        )
    except (KeyError, TypeError, ValueError, ZeroDivisionError):
        return 0
    return max(0, rounds - rounds_of(params))


def supports_initiator2(ext: "RtlsExtension", system_id: int) -> bool:
    """Whether the anchor's firmware has ``UWB_INIT2_MAC`` (cached)."""
    device = ext._require_protocol().devices.get(system_id)
    return device is not None and INIT2_PARAM in device.params


def _a0(ext: "RtlsExtension", views: Sequence["AnchorView"]) -> Optional["AnchorView"]:
    return next(
        (v for v in views if v["online"] and v["role"] == "anchor-initiator"), None
    )


def cell_initiator2(
    ext: "RtlsExtension", views: Sequence["AnchorView"]
) -> Optional["AnchorView"]:
    """The cell's B, as the online A0 stores it; None for none or unknown."""
    a0 = _a0(ext, views)
    if a0 is None:
        return None
    mac = int(_params(ext, a0["systemId"]).get(INIT2_PARAM) or 0)
    if not mac:
        return None
    for view in views:
        if view["online"] and _params(ext, view["systemId"]).get("UWB_MAC") == mac:
            return view
    return None


@dataclass(frozen=True)
class InitiatorPlan:
    """What a survey commit writes of the initiators."""

    #: B's MAC, 0 for none
    b_mac: int
    #: the block every device gets, None to leave the block as it is
    block_ms: Optional[int]
    #: each anchor's ``UWB_REF2_MM``
    references: dict[int, int] = field(default_factory=dict)

    @property
    def json(self) -> dict[str, Any]:
        return {"bMac": self.b_mac, "blockMs": self.block_ms}


def plan_initiators(
    ext: "RtlsExtension",
    anchors: Sequence["Anchor"],
    b: Optional[int],
    measurements: Mapping[tuple[int, int], "DirectedRange"],
) -> tuple[Optional[InitiatorPlan], Optional[str]]:
    """The writes of a commit whose B is ``b`` (system ID, None for none),
    or why they cannot be made. No plan when the anchors' firmware has no
    B and none is chosen: the commit then writes the positions only."""
    a0 = next((a for a in anchors if not a.boot_responder), None)
    supported = a0 is not None and supports_initiator2(ext, a0.system_id)
    if not supported:
        if b is None:
            return None, None
        return None, "The anchors' firmware has one initiator"
    assert a0 is not None
    params = _params(ext, a0.system_id)
    block = params.get(BLOCK_PARAM)
    rounds = 2 if b is not None else 1
    target = None
    if block is not None and rounds != rounds_of(params):
        target = (int(block) // rounds_of(params)) * rounds
    elif block is None and b is not None:
        return None, "A0's block is not read yet"
    by_id = {anchor.system_id: anchor for anchor in anchors}
    references = {}
    for anchor in anchors:
        measured = None if b is None else measurements.get((b, anchor.system_id))
        usable = measured is not None and measured.usable and anchor.system_id != b
        references[anchor.system_id] = (
            round(measured.range_m * 1000) if usable and measured else 0
        )
    b_mac = 0 if b is None else by_id[b].mac
    return InitiatorPlan(b_mac, target, references), None


async def _write(
    ext: "RtlsExtension", system_id: int, name: str, value: int
) -> Optional[str]:
    """Writes one value; why it failed, None when the device took it."""
    try:
        ack = await ext.set_param(system_id, name, value, _TYPES[name], exact=True)
    except trio.TooSlowError:
        return f"no answer to {name}={value}"
    except KeyError:
        return "offline"
    return None if ack["accepted"] else f"refused {name}={value}"


async def _write_each(
    ext: "RtlsExtension", ids: Sequence[int], name: str, values: Mapping[int, int]
) -> dict[int, str]:
    """Writes ``name`` to every device of ``ids`` at once; why each that
    failed did."""
    failures: dict[int, str] = {}

    async def write(system_id: int) -> None:
        failure = await _write(ext, system_id, name, values[system_id])
        if failure is not None:
            failures[system_id] = failure

    async with trio.open_nursery() as nursery:
        for system_id in ids:
            nursery.start_soon(write, system_id)
    return failures


async def apply_initiators(
    ext: "RtlsExtension", anchors: Sequence["Anchor"], plan: InitiatorPlan
) -> tuple[dict[str, dict[str, Any]], set[int]]:
    """Writes the plan: the tags' block, then on the anchors the block and B
    in the order that keeps the rounds inside the block, then the references
    to B. Returns the failed devices' ``results`` entries and the anchors
    that did not take every write. A tag that fails stops the apply before
    any anchor is written."""
    from .cell_settings import tag_ids

    results: dict[str, dict[str, Any]] = {}
    names = {anchor.system_id: anchor.name for anchor in anchors}
    failed: set[int] = set()

    def fail(failures: Mapping[int, str]) -> None:
        for system_id, why in failures.items():
            name = names.get(system_id, f"tag {system_id}")
            results[str(system_id)] = {"written": "failed", "detail": f"{name}: {why}"}
            failed.add(system_id)

    ids = [anchor.system_id for anchor in anchors]
    if plan.block_ms is not None:
        tags = tag_ids(ext)
        fail(
            await _write_each(
                ext, tags, BLOCK_PARAM, dict.fromkeys(tags, plan.block_ms)
            )
        )
        if failed:
            return results, set(ids)
    # a reference to the old B would read as a moved anchor once the new B runs
    stale = [
        system_id
        for system_id in ids
        if int(_params(ext, system_id).get(INIT2_PARAM) or 0) != plan.b_mac
        and int(_params(ext, system_id).get(REF2_PARAM) or 0) != 0
    ]
    fail(await _write_each(ext, stale, REF2_PARAM, dict.fromkeys(stale, 0)))
    steps = [(INIT2_PARAM, plan.b_mac)]
    if plan.block_ms is not None:
        block_step = (BLOCK_PARAM, plan.block_ms)
        steps = [block_step, *steps] if plan.b_mac else [*steps, block_step]
    for name, value in steps:
        live = [system_id for system_id in ids if system_id not in failed]
        fail(await _write_each(ext, live, name, dict.fromkeys(live, value)))
    live = [system_id for system_id in ids if system_id not in failed]
    fail(await _write_each(ext, live, REF2_PARAM, plan.references))
    return results, failed & set(ids)


def initiator_lock_warnings(
    ext: "RtlsExtension", views: Sequence["AnchorView"]
) -> list["LockWarning"]:
    """The lock preflight's warnings on the cell's initiators: A's power,
    A's and B's battery, and a block with a spare round."""
    from .survey_initiators import Member, Power, power_warnings

    a0 = _a0(ext, views)
    if a0 is None:
        return []
    b = cell_initiator2(ext, views)

    def member(view: "AnchorView") -> Member:
        return Member(
            view["systemId"], 0, (0.0, 0.0, 0.0), Power.from_stats(view["stats"])
        )

    warnings: list["LockWarning"] = []
    for entry in power_warnings(member(a0), None if b is None else member(b)):
        name = next(v["name"] for v in views if v["systemId"] == entry["device"])
        warnings.append(
            {
                "code": entry["code"],
                "device": entry["device"],
                "detail": f"{name}: {entry['detail']}",
            }
        )
    params = _params(ext, a0["systemId"])
    spare = spare_rounds(params)
    if spare:
        warnings.append(
            {
                "code": "spare-round",
                "device": a0["systemId"],
                "detail": (
                    f"{a0['name']}: the block holds {spare} round(s) more than the "
                    "cell has initiators; tags listen to an empty round in every block"
                ),
            }
        )
    return warnings
