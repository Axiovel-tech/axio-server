"""The initiators' commit, cell apply and lock against the faults a real
cell has: an anchor that restarts mid-commit, a lost parameter reply, a tag
or a table that disagrees, an apply between two commits, a survey without
A0 (rtls/survey.py, initiators.py, cell_settings.py)."""

import time
from dataclasses import replace

import pytest
from anchor_lock_support import _anchor, _lock
from cell_settings_support import _record_writes
from cell_settings_support import _request as cell_request
from rtls_support import discover, set_fake_param
from rtlslink.dialect import load_dialect
from rtlslink.protocol import PARAM_ACK_FAILED, STATS_OUTPUT_FIELDS
from survey_support import (
    DUAL_PARAMS,
    FLAT,
    TIERS,
    commit,
    forget,
    measure,
    mute,
    request,
    store,
    survey_cell,
)

from flockwave.server.ext.rtls import initiators
from flockwave.server.ext.rtls.survey import Survey
from flockwave.server.message_hub import MessageHub
from flockwave.server.model.builders import FlockwaveMessageBuilder

TAG = 42
A0, B = 201, 207


@pytest.fixture(scope="module")
def dialect():
    return load_dialect()


@pytest.fixture
def hub():
    return MessageHub()


@pytest.fixture
def builder():
    return FlockwaveMessageBuilder()


@pytest.fixture
async def cell(dialect, nursery, autojump_clock):
    return await survey_cell(dialect, nursery, TIERS, params=DUAL_PARAMS)


def _dual(cell, block=40, b_mac=7):
    """Every anchor runs B at this block, and the server has read it."""
    for system_id in TIERS:
        store(cell, system_id, "UWB_INIT2_MAC", b_mac)
        store(cell, system_id, "UWB_BLOCK_MS", block)


def _refuse(cell, system_id, name, times=1):
    """The device refuses the next ``times`` writes of ``name``."""
    device, parser = cell.devices[system_id], cell.dialect.MAVLink(None)
    handle, left = device.handle, [times]

    def refusing(data):
        message = (parser.parse_buffer(data) or [None])[0]
        if (
            message is not None
            and message.get_type() == "PARAM_EXT_SET"
            and message.param_id == name
            and left[0] > 0
        ):
            left[0] -= 1
            kept, device.set_result = device.set_result, PARAM_ACK_FAILED
            try:
                return handle(data)
            finally:
                device.set_result = kept
        return handle(data)

    device.handle = refusing


def _block(cell, system_id):
    return int.from_bytes(cell.devices[system_id].params["UWB_BLOCK_MS"][0], "little")


def _codes(body, code):
    return [w["device"] for w in body["warnings"] if w["code"] == code]


@pytest.mark.parametrize("after", [(TAG, "UWB_BLOCK_MS"), (203, "UWB_LOC")])
async def test_an_anchor_that_restarts_during_the_commit_ends_it(
    cell, builder, hub, after
):
    await measure(cell, builder, hub)
    writes = _record_writes(cell.ext)
    write = cell.ext.set_param

    async def set_param(system_id, name, *args, **kwargs):
        ack = await write(system_id, name, *args, **kwargs)
        if (system_id, name) == after:
            await cell.report(ids=[203], boots=4.0)
        return ack

    cell.ext.set_param = set_param

    answer = await commit(cell, builder, hub)

    reason = "RTLS anchor A2 restarted since it was surveyed; survey again"
    assert (answer["result"], answer["reason"]) == ("incomplete", reason)
    assert answer["survey"]["reason"] == reason
    if after[0] == TAG:
        assert set(writes) == {TAG}
        entry = answer["survey"]["commit"]["results"]["203"]
        assert entry == {"written": "failed", "detail": reason}
    again = await commit(cell, builder, hub)
    assert (again["result"], again["reason"]) == ("refused", reason)


async def test_going_back_to_one_initiator_brings_the_tags_back(cell, builder, hub):
    await measure(cell, builder, hub)
    _refuse(cell, A0, "UWB_BLOCK_MS")
    answer = await commit(cell, builder, hub)
    assert answer["result"] == "incomplete"
    assert _block(cell, TAG) == 40

    await request(cell, builder, hub, "initiators", b=None)
    writes = _record_writes(cell.ext)
    answer = await commit(cell, builder, hub)

    assert answer["result"] == "committed", answer["reason"]
    assert writes[TAG] == [("UWB_BLOCK_MS", 20)]
    assert {_block(cell, system_id) for system_id in (TAG, *TIERS)} == {20}


async def test_a_cell_apply_drops_the_held_commit(cell, builder, hub):
    _dual(cell, block=24)
    await measure(cell, builder, hub)
    cell.location_refusing.add(203)
    answer = await commit(cell, builder, hub)
    assert answer["result"] == "incomplete"
    cell.location_refusing.clear()

    body = await cell_request(cell.ext, builder, hub, rateHz=50)
    assert body["result"] == "applied", body["reason"]
    writes = _record_writes(cell.ext)
    answer = await commit(cell, builder, hub)

    assert answer["result"] == "committed", answer["reason"]
    assert writes[TAG] == [("UWB_BLOCK_MS", 40)]
    assert {_block(cell, system_id) for system_id in (TAG, *TIERS)} == {40}


async def test_a_refused_commit_leaves_the_block_to_start_from_unset(
    cell, builder, hub
):
    _dual(cell, block=24)
    await measure(cell, builder, hub)
    unmute = mute(cell, A0, "UWB_INIT2_MAC")
    answer = await commit(cell, builder, hub)
    assert answer["result"] == "refused"

    unmute()
    writes = _record_writes(cell.ext)
    answer = await commit(cell, builder, hub)

    assert answer["result"] == "committed", answer["reason"]
    assert writes[TAG] == [("UWB_BLOCK_MS", 24)]


async def test_a_rate_apply_reads_a0s_b_first(cell, builder, hub):
    _dual(cell)
    forget(cell, A0, "UWB_INIT2_MAC")
    writes = _record_writes(cell.ext)

    body = await cell_request(cell.ext, builder, hub, rateHz=83)

    assert body["result"] == "applied", body["reason"]
    assert writes[TAG] == [("UWB_BLOCK_MS", 24)]


async def test_a_rate_apply_waits_for_a0s_b(cell, builder, hub):
    _dual(cell)
    mute(cell, A0, "UWB_INIT2_MAC")
    writes = _record_writes(cell.ext)

    body = await cell_request(cell.ext, builder, hub, rateHz=83)

    assert (body["result"], body["reason"]) == ("refused", "A0's settings not read yet")
    assert writes == {}


async def test_a_new_b_clears_references_the_server_has_not_read(cell, builder, hub):
    _dual(cell, b_mac=5)
    for system_id in (203, 204):
        store(cell, system_id, "UWB_REF2_MM", 5800, "uint32")
        forget(cell, system_id, "UWB_REF2_MM")
    _refuse(cell, 204, "UWB_REF2_MM")
    await measure(cell, builder, hub)
    writes = _record_writes(cell.ext)

    answer = await commit(cell, builder, hub)

    assert answer["result"] == "incomplete"
    assert writes[203][:3] == [
        ("UWB_REF2_MM", 0),
        ("UWB_BLOCK_MS", 40),
        ("UWB_INIT2_MAC", 7),
    ]
    # B changes only on an anchor that cleared its old reference
    assert writes[204] == [("UWB_REF2_MM", 0)]


async def test_the_lock_reads_b_again_before_it_warns(cell, builder, hub):
    _dual(cell)
    # written past this server: neither the cell code nor the survey changes
    set_fake_param(cell.devices[203], "UWB_INIT2_MAC", 5, "uint16")

    body = await _lock(cell.ext, builder, hub)

    assert _codes(body, "b-differs") == [203]


async def test_the_lock_warns_when_a0_does_not_hear_b(cell, builder, hub, monkeypatch):
    monkeypatch.setattr(initiators, "_SDK_RDEV2", True)
    _dual(cell)
    store(cell, A0, "UWB_REF2_MM", 5000, "uint32")
    await cell.report(ids=[A0])

    body = await _lock(cell.ext, builder, hub)

    assert _codes(body, "b-not-heard") == [A0]


async def test_without_the_sdks_rdev2_no_anchor_is_said_not_to_hear_b(
    cell, builder, hub, monkeypatch
):
    monkeypatch.setattr(initiators, "_SDK_RDEV2", False)
    _dual(cell)
    store(cell, 203, "UWB_REF2_MM", 5000, "uint32")
    await cell.report(ids=[203])

    body = await _lock(cell.ext, builder, hub)

    assert _codes(body, "b-not-heard") == []


@pytest.mark.skipif(
    "rdev2" not in STATS_OUTPUT_FIELDS, reason="the installed rtlslink drops rdev2"
)
async def test_rdev2_from_the_wire_says_the_anchor_hears_b(cell, builder, hub):
    _dual(cell)
    store(cell, 203, "UWB_REF2_MM", 5000, "uint32")
    device = cell.devices[203]

    await cell.ext._process_datagram(
        device.named_value_float("rdev2", 0.001, 1), device.address, time.monotonic()
    )

    assert cell.ext._stats[203]["rangeDeviation2M"] == pytest.approx(0.001)
    body = await _lock(cell.ext, builder, hub)
    assert _codes(body, "b-not-heard") == []


async def test_a_device_whose_role_is_not_read_stops_the_commit(
    cell, builder, hub, dialect
):
    await measure(cell, builder, hub)
    joined = _anchor(dialect, 209, role=3, mac=9)
    joined.drop_from_list = {"UWB_ROLE"}
    joined.respond_to_read = False
    cell.ext.routes[joined.address] = joined
    await discover(cell.ext, joined)
    writes = _record_writes(cell.ext)

    answer = await commit(cell, builder, hub)

    assert answer["result"] == "refused"
    assert answer["reason"].endswith("role not read yet")
    assert writes == {}


async def test_a_survey_without_a0_clears_the_references_to_b(
    dialect, nursery, autojump_clock, builder, hub
):
    cell = await survey_cell(dialect, nursery, FLAT, params=DUAL_PARAMS)
    for system_id in FLAT:
        store(cell, system_id, "UWB_INIT2_MAC", 4)
        store(cell, system_id, "UWB_BLOCK_MS", 40)
        reference = 0 if system_id == 204 else 1000
        store(cell, system_id, "UWB_REF2_MM", reference, "uint32")
    await cell.asleep(A0)
    group = [202, 203, 204]
    await measure(cell, builder, hub, anchors=group)
    writes = _record_writes(cell.ext)

    answer = await commit(cell, builder, hub, reporting=group)

    assert answer["result"] == "committed", answer["reason"]
    assert TAG not in writes
    assert [name for name, _ in writes[204]] == ["UWB_LOC"]
    for system_id in (202, 203):
        assert [name for name, _ in writes[system_id]] == ["UWB_REF2_MM", "UWB_LOC"]
        assert writes[system_id][0] == ("UWB_REF2_MM", 0)


async def test_a_b_an_anchors_table_lacks_is_refused_before_any_write(
    cell, builder, hub
):
    await measure(cell, builder, hub)
    store(cell, 203, "UWB_AN6_MAC", 99)
    writes = _record_writes(cell.ext)

    answer = await commit(cell, builder, hub)

    assert (answer["result"], answer["reason"]) == (
        "refused",
        "RTLS anchor A2: row 6 of its table is UWB_MAC 99, not B's 7",
    )
    assert writes == {}


async def test_a_commit_keeps_an_odd_block_with_the_same_initiators(cell, builder, hub):
    _dual(cell, block=25)
    await measure(cell, builder, hub)
    writes = _record_writes(cell.ext)

    answer = await commit(cell, builder, hub)

    assert answer["result"] == "committed", answer["reason"]
    assert writes[TAG] == [("UWB_BLOCK_MS", 25)]


async def test_the_operators_b_outlasts_a_fit_that_recommends_it(
    cell, builder, hub, monkeypatch
):
    await measure(cell, builder, hub)
    picks, choice_of = iter([205, B]), Survey._choice

    def choice(self, run, fit):
        found, b = choice_of(self, run, fit), next(picks)
        return replace(found, recommended=replace(found.recommended, b=b), b=b)

    monkeypatch.setattr(Survey, "_choice", choice)
    await request(cell, builder, hub, "initiators", b=205)
    answer = await request(cell, builder, hub, "fit")
    assert answer["survey"]["initiators"]["overridden"] is False

    answer = await request(cell, builder, hub, "fit")

    initiators_json = answer["survey"]["initiators"]
    assert (initiators_json["b"], initiators_json["overridden"]) == (205, True)


async def test_choosing_initiators_needs_b(cell, builder, hub):
    await measure(cell, builder, hub)

    answer = await request(cell, builder, hub, "initiators")

    assert answer["type"] == "ACK-NAK"
    assert cell.ext._survey.json["initiators"]["b"] == B


async def test_the_cell_names_bs_mac(cell):
    def settings():
        return cell.ext._inf_body(time.monotonic())["cellSettings"]

    assert settings()["secondInitiatorMac"] == 0
    store(cell, A0, "UWB_INIT2_MAC", 99)
    assert (settings()["secondInitiatorMac"], settings()["secondInitiator"]) == (
        99,
        None,
    )
    forget(cell, A0, "UWB_INIT2_MAC")
    assert settings()["secondInitiatorMac"] is None
