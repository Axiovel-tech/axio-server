"""The cell's initiators as the firmware names them, and their apply.

The one module that knows the firmware contract (AxioStack
``contracts/rtls-client-api.md``, "Initiators"): A is A0, the anchor in row
0 of the table; B is ``UWB_INIT2_MAC`` on every anchor, 0 for none; each
anchor stores its surveyed range to B as ``UWB_REF2_MM``. The block holds
one round per initiator, so a cell with B runs twice the preset's block.
A survey commit applies the choice: every online tag's block first, then on
the anchors the block and B in the order that keeps the rounds inside the
block, then each anchor's reference to B.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Optional

import trio
from rtlslink.protocol import STATS_OUTPUT_FIELDS

from .anchor_sleep import lacks_param

if TYPE_CHECKING:
    from .anchor_lock import AnchorView, LockWarning
    from .extension import RtlsExtension
    from .survey_fit import DirectedRange
    from .survey_group import Anchor

__all__ = (
    "INIT2_PARAM",
    "InitiatorPlan",
    "REF2_PARAM",
    "a0_rounds",
    "apply_initiators",
    "cell_baseline",
    "cell_initiator2",
    "initiator2_support",
    "initiator_lock_warnings",
    "per_round",
    "plan_initiators",
    "read_initiator_params",
    "rounds_of",
)

INIT2_PARAM = "UWB_INIT2_MAC"
REF2_PARAM = "UWB_REF2_MM"
BLOCK_PARAM = "UWB_BLOCK_MS"
_TYPES = {BLOCK_PARAM: "uint16", INIT2_PARAM: "uint16", REF2_PARAM: "uint32"}

#: RSTU per millisecond: a round of ``UWB_SLOTS_RR`` slots of
#: ``UWB_SLOT_RSTU`` fits so many times in a block of ``UWB_BLOCK_MS``
_RSTU_PER_MS = 1200
#: the most rounds a tag listens to in a block (rtls-link-zephyr #458)
_TAG_ROUNDS = 2
#: whether the installed rtlslink passes an anchor's range check against B
#: on: without it no anchor would seem to hear B
_SDK_RDEV2 = "rdev2" in STATS_OUTPUT_FIELDS


def _params(ext: "RtlsExtension", system_id: int) -> dict[str, Any]:
    from .extension import _decoded_device_params

    device = ext._require_protocol().devices.get(system_id)
    return {} if device is None else _decoded_device_params(device)


def rounds_of(params: Mapping[str, Any]) -> int:
    """How many initiators an anchor's parameters name: 2 with B, else 1."""
    return 2 if int(params.get(INIT2_PARAM) or 0) else 1


def a0_rounds(ext: "RtlsExtension", system_id: int) -> Optional[int]:
    """How many initiators A0 names: 1 on firmware without B; None while its
    B is not read."""
    supported = initiator2_support(ext, system_id)
    if supported is None:
        return None
    return rounds_of(_params(ext, system_id)) if supported else 1


def cell_baseline(
    ext: "RtlsExtension", anchors: Sequence["Anchor"]
) -> Optional[tuple[int, int]]:
    """The group's A0's block and its number of initiators, read together;
    None while either is not read or A0 is not in the group."""
    a0 = next((a for a in anchors if not a.boot_responder), None)
    if a0 is None:
        return None
    block = _params(ext, a0.system_id).get(BLOCK_PARAM)
    rounds = a0_rounds(ext, a0.system_id)
    return None if block is None or rounds is None else (int(block), rounds)


def per_round(params: Mapping[str, Any]) -> dict[str, Any]:
    """An anchor's parameters with the block of one round, which is what a
    rate preset names; without a block when it does not split evenly."""
    block = params.get(BLOCK_PARAM)
    if block is None:
        return dict(params)
    rounds = rounds_of(params)
    if int(block) % rounds:
        return {k: v for k, v in params.items() if k != BLOCK_PARAM}
    return {**params, BLOCK_PARAM: int(block) // rounds}


def spare_rounds(params: Mapping[str, Any]) -> int:
    """How many more rounds A0's block holds than it has initiators, of
    those a tag listens to."""
    try:
        block = int(params[BLOCK_PARAM])
        rounds = (block * _RSTU_PER_MS) // (
            int(params["UWB_SLOTS_RR"]) * int(params["UWB_SLOT_RSTU"])
        )
    except (KeyError, TypeError, ValueError, ZeroDivisionError):
        return 0
    return max(0, min(rounds, _TAG_ROUNDS) - rounds_of(params))


def initiator2_support(ext: "RtlsExtension", system_id: int) -> Optional[bool]:
    """Whether the anchor's firmware has ``UWB_INIT2_MAC``; None while its
    parameters are not read."""
    device = ext._require_protocol().devices.get(system_id)
    if device is None:
        return None
    if INIT2_PARAM in device.params:
        return True
    return False if lacks_param(device, INIT2_PARAM) else None


def _a0(views: Sequence["AnchorView"]) -> Optional["AnchorView"]:
    return next(
        (v for v in views if v["online"] and v["role"] == "anchor-initiator"), None
    )


def cell_initiator2(
    ext: "RtlsExtension", views: Sequence["AnchorView"]
) -> tuple[int, Optional["AnchorView"]]:
    """B's MAC as the online A0 stores it (0 for none, or while A0 is not
    online) and B, online or not; None when no known anchor has that MAC."""
    a0 = _a0(views)
    if a0 is None:
        return 0, None
    mac = int(_params(ext, a0["systemId"]).get(INIT2_PARAM) or 0)
    system_id = ext._anchor_system_ids().get(mac) if mac else None
    return mac, next((v for v in views if v["systemId"] == system_id), None)


@dataclass(frozen=True)
class InitiatorPlan:
    """What a survey commit writes of the initiators."""

    #: B's MAC, 0 for none; None when the commit keeps the block and B
    b_mac: Optional[int]
    #: the block every tag and anchor gets; None with ``b_mac``
    block_ms: Optional[int]
    #: each anchor's ``UWB_REF2_MM``
    references: dict[int, int] = field(default_factory=dict)


def _cached(ext: "RtlsExtension", system_id: int, name: str) -> Optional[int]:
    value = _params(ext, system_id).get(name)
    return None if value is None else int(value or 0)


def _may_hold_reference(ext: "RtlsExtension", system_id: int) -> bool:
    """Whether an anchor may store a reference to B: a non-zero one, or one
    not read yet on firmware that may have it."""
    device = ext._require_protocol().devices.get(system_id)
    if device is None:
        return False
    stored = _cached(ext, system_id, REF2_PARAM)
    if stored is None:
        return INIT2_PARAM in device.params and not lacks_param(device, REF2_PARAM)
    return stored != 0


def _table(ext: "RtlsExtension", system_id: int) -> Optional[list[int]]:
    """An anchor's stored table, row by row; None while a row is not read."""
    params = _params(ext, system_id)
    rows = [
        params.get(f"UWB_AN{i}_MAC")
        for i in range(int(params.get("UWB_AN_COUNT") or 0))
    ]
    return None if not rows or None in rows else [int(mac) for mac in rows]


def _table_refusal(
    ext: "RtlsExtension", anchors: Sequence["Anchor"], a0: int, b_mac: int
) -> Optional[str]:
    """Why an anchor of the group would refuse B: the firmware takes only a
    MAC that is in exactly one of rows 1..N-1 of its table. A row is named
    by where A0's table has B."""
    reference = _table(ext, a0) or []
    expected = reference.index(b_mac) if b_mac in reference else None
    for anchor in anchors:
        rows = _table(ext, anchor.system_id)
        if rows is None:
            return f"{anchor.name}: its anchor table is not read yet"
        hits = [i for i, mac in enumerate(rows) if mac == b_mac]
        if len(hits) == 1 and hits[0] > 0:
            continue
        if hits and hits[0] == 0:
            why = f"B (UWB_MAC {b_mac}) is row 0 of its table, the time reference"
        elif hits:
            why = f"B (UWB_MAC {b_mac}) is in rows {', '.join(map(str, hits))} of its table"
        elif expected is not None and expected < len(rows):
            why = f"row {expected} of its table is UWB_MAC {rows[expected]}, not B's {b_mac}"
        else:
            why = f"B (UWB_MAC {b_mac}) is in no row of its table"
        return f"{anchor.name}: {why}"
    return None


def plan_initiators(
    ext: "RtlsExtension",
    anchors: Sequence["Anchor"],
    b: Optional[int],
    measurements: Mapping[tuple[int, int], "DirectedRange"],
    baseline: Optional[tuple[int, int]],
) -> tuple[Optional[InitiatorPlan], Optional[str]]:
    """The writes of a commit whose B is ``b`` (system ID, None for none),
    or why they cannot be made. ``baseline`` is A0's block and number of
    initiators as the cell ran them before the run's first commit: a commit
    that wrote A0's block but not its B leaves the two disagreeing. The
    block stays exact while the number of initiators does.

    Without A0 in the group the commit keeps the block and B, and clears
    the references to B it can no longer vouch for; without B on the
    firmware it writes the positions only."""
    a0 = next((a for a in anchors if not a.boot_responder), None)
    if a0 is None:
        if b is not None:
            return None, "A0, the time reference, is not in the survey"
        stale = [a.system_id for a in anchors if _may_hold_reference(ext, a.system_id)]
        return (
            InitiatorPlan(None, None, dict.fromkeys(stale, 0)) if stale else None
        ), None
    supported = initiator2_support(ext, a0.system_id)
    if supported is False:
        return None, None if b is None else "The anchors' firmware has one initiator"
    if supported is None:
        return None, "A0's parameters are not read yet"
    if baseline is None:
        return None, "A0's block is not read yet"
    block, before = baseline
    rounds = 2 if b is not None else 1
    if rounds != before and block % before:
        return None, (
            f"A0's block of {block} ms does not split into its {before} rounds; "
            "apply a ranging rate in the cell settings first"
        )
    target = block if rounds == before else block // before * rounds
    by_id = {anchor.system_id: anchor for anchor in anchors}
    b_mac = 0 if b is None else by_id[b].mac
    if b_mac:
        reason = _table_refusal(ext, anchors, a0.system_id, b_mac)
        if reason is not None:
            return None, reason
    references = {}
    for anchor in anchors:
        measured = None if b is None else measurements.get((b, anchor.system_id))
        usable = measured is not None and measured.usable and anchor.system_id != b
        references[anchor.system_id] = (
            round(measured.range_m * 1000) if usable and measured else 0
        )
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
    ext: "RtlsExtension",
    anchors: Sequence["Anchor"],
    plan: InitiatorPlan,
    tags: Sequence[int],
    stop: Callable[[], Optional[str]],
) -> tuple[dict[str, dict[str, Any]], set[int], Optional[str]]:
    """Writes the plan: the block to every one of ``tags``, then on the
    anchors the block and B in the order that keeps the rounds inside the
    block, then the references to B. Returns the failed devices' ``results``
    entries, the anchors that did not take every write, and why the apply
    stopped early: a tag that fails stops it before any anchor is written,
    and so does ``stop`` naming a reason before a write."""
    results: dict[str, dict[str, Any]] = {}
    names = {anchor.system_id: anchor.name for anchor in anchors}
    ids = [anchor.system_id for anchor in anchors]
    failed: set[int] = set()

    def fail(failures: Mapping[int, str]) -> None:
        for system_id, why in failures.items():
            name = names.get(system_id, f"tag {system_id}")
            results[str(system_id)] = {"written": "failed", "detail": f"{name}: {why}"}
            failed.add(system_id)

    def live() -> list[int]:
        return [system_id for system_id in ids if system_id not in failed]

    async def phase(name: str, values: Mapping[int, int]) -> Optional[str]:
        """Writes ``values`` at once, unless ``stop`` names a reason first."""
        reason = stop()
        if reason is None:
            fail(await _write_each(ext, list(values), name, values))
        return reason

    reason: Optional[str] = None
    if plan.block_ms is not None and plan.b_mac is not None:
        block, b_mac = plan.block_ms, plan.b_mac
        reason = await phase(BLOCK_PARAM, dict.fromkeys(tags, block))
        if reason is not None or failed:
            return results, set(ids), reason
        # a reference to the old B would read as a moved anchor once the new
        # B runs: cleared wherever B may change, before B does
        stale = [
            system_id
            for system_id in ids
            if _cached(ext, system_id, INIT2_PARAM) != b_mac
            and _may_hold_reference(ext, system_id)
        ]
        reason = await phase(REF2_PARAM, dict.fromkeys(stale, 0))
        order = [(BLOCK_PARAM, block), (INIT2_PARAM, b_mac)]
        for name, value in order if b_mac else order[::-1]:
            reason = reason or await phase(name, dict.fromkeys(live(), value))
    references = {i: v for i, v in plan.references.items() if i in live()}
    reason = reason or await phase(REF2_PARAM, references)
    return results, set(ids) if reason else failed & set(ids), reason


async def read_initiator_params(
    ext: "RtlsExtension", views: Sequence["AnchorView"], *, timeout: float = 1.0
) -> None:
    """Reads B and the reference to it of every online anchor that has them:
    a write past this server changes neither the cell code nor the survey
    ID, so the cache may be old."""
    devices = ext._require_protocol().devices

    async def read(system_id: int, name: str) -> None:
        with suppress(KeyError, trio.TooSlowError):
            await ext.get_param(system_id, name, timeout=timeout)

    async with trio.open_nursery() as nursery:
        for view in views:
            device = devices.get(view["systemId"]) if view["online"] else None
            if device is None or INIT2_PARAM not in device.params:
                continue
            for name in (INIT2_PARAM, REF2_PARAM):
                if not lacks_param(device, name):
                    nursery.start_soon(read, view["systemId"], name)


def initiator_lock_warnings(
    ext: "RtlsExtension", views: Sequence["AnchorView"]
) -> list["LockWarning"]:
    """The lock preflight's warnings on the cell's initiators: A's power,
    A's and B's battery, a B no known anchor has, an anchor that stores
    another B or does not hear B, and a block with a spare round."""
    from .anchor_lock import _warning
    from .survey_initiators import Member, Power, power_warnings

    a0 = _a0(views)
    if a0 is None:
        return []
    mac, b = cell_initiator2(ext, views)

    def member(view: "AnchorView") -> Member:
        return Member(
            view["systemId"], 0, (0.0, 0.0, 0.0), Power.from_stats(view["stats"])
        )

    warnings: list["LockWarning"] = []
    for entry in power_warnings(member(a0), None if b is None else member(b)):
        name = next(v["name"] for v in views if v["systemId"] == entry["device"])
        warnings.append(
            _warning(entry["code"], entry["device"], f"{name}: {entry['detail']}")
        )
    if mac and b is None:
        warnings.append(
            _warning(
                "b-unknown",
                a0["systemId"],
                f"{a0['name']}: B is UWB_MAC {mac}, which no known anchor has",
            )
        )
    for view in views:
        if not view["online"]:
            continue
        system_id, name, stats = view["systemId"], view["name"], view["stats"]
        params = _params(ext, system_id)
        stored = params.get(INIT2_PARAM)
        if view is not a0 and stored is not None and int(stored or 0) != mac:
            warnings.append(
                _warning(
                    "b-differs",
                    system_id,
                    f"{name} stores B as UWB_MAC {stored}, A0 {mac}",
                )
            )
        if (
            _SDK_RDEV2
            and stats
            and stats.get("powerState") in (None, "operating")
            and int(params.get(REF2_PARAM) or 0)
            and stats.get("rangeDeviation2M") is None
        ):
            warnings.append(
                _warning("b-not-heard", system_id, f"{name} does not hear B")
            )
    spare = spare_rounds(_params(ext, a0["systemId"]))
    if spare:
        warnings.append(
            _warning(
                "spare-round",
                a0["systemId"],
                f"{a0['name']}: the block holds {spare} round(s) more than the "
                "cell has initiators; tags listen to an empty round in every block",
            )
        )
    return warnings
