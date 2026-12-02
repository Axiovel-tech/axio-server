"""The initiators on a surveyed cell: the recommendation in the survey state,
the operator's choice (X-RTLS-SURVEY ``initiators``), its apply at the
commit, and the cell's pair in the lock preflight, the cell settings and the
range check (rtls/survey.py, initiators.py, survey_view.py)."""

import math
import time

import pytest
from anchor_lock_support import _lock
from cell_settings_support import _record_writes, _request
from rtls_support import set_fake_param
from rtlslink.dialect import load_dialect
from rtlslink.protocol import PARAM_ACK_FAILED
from survey_support import (
    DUAL_PARAMS,
    TIERS,
    commit,
    forget,
    measure,
    mute,
    request,
    survey_cell,
)
from survey_support import store as _store

from flockwave.server.ext.rtls import initiators
from flockwave.server.ext.rtls.initiators import per_round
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


def _range_mm(a, b):
    return round(math.dist(TIERS[a], TIERS[b]) * 1000)


async def test_a_fit_carries_the_recommended_initiators(cell, builder, hub):
    state = await measure(cell, builder, hub)

    assert state["initiators"] == {
        "supported": True,
        "a": A0,
        "b": B,
        "overridden": False,
        "recommended": {"a": A0, "b": B, "weak": False, "role": "time-reference"},
        "warnings": [],
    }


async def test_the_commit_applies_b_tags_first_then_the_anchors(cell, builder, hub):
    await measure(cell, builder, hub)
    writes = _record_writes(cell.ext)

    answer = await commit(cell, builder, hub)

    assert answer["result"] == "committed", answer["reason"]
    # one 20 ms round per initiator
    assert writes[TAG] == [("UWB_BLOCK_MS", 40)]
    for system_id in TIERS:
        names = [(name, value) for name, value in writes[system_id]][:3]
        reference = 0 if system_id == B else _range_mm(B, system_id)
        assert names == [
            ("UWB_BLOCK_MS", 40),
            ("UWB_INIT2_MAC", 7),
            ("UWB_REF2_MM", reference),
        ]
        assert writes[system_id][3][0] == "UWB_LOC"
    assert answer["survey"]["initiators"]["b"] == B


async def test_a_new_b_clears_the_old_reference_first(cell, builder, hub):
    old_b = 203
    for system_id in TIERS:
        _store(cell, system_id, "UWB_INIT2_MAC", 3)
        _store(cell, system_id, "UWB_BLOCK_MS", 40)
        reference = 0 if system_id == old_b else 5000
        _store(cell, system_id, "UWB_REF2_MM", reference, "uint32")
    await measure(cell, builder, hub)
    writes = _record_writes(cell.ext)

    answer = await commit(cell, builder, hub)

    assert answer["result"] == "committed", answer["reason"]
    assert writes[old_b][:2] == [("UWB_BLOCK_MS", 40), ("UWB_INIT2_MAC", 7)]
    for system_id in set(TIERS) - {old_b}:
        assert writes[system_id][:3] == [
            ("UWB_REF2_MM", 0),
            ("UWB_BLOCK_MS", 40),
            ("UWB_INIT2_MAC", 7),
        ]


async def test_one_initiator_on_a_cell_that_has_one_writes_its_block_again(
    cell, builder, hub
):
    await measure(cell, builder, hub)
    answer = await request(cell, builder, hub, "initiators", b=None)
    assert (answer["result"], answer["survey"]["initiators"]["overridden"]) == (
        "selected",
        True,
    )
    codes = [w["code"] for w in answer["survey"]["initiators"]["warnings"]]
    assert codes == ["single-initiator"]
    writes = _record_writes(cell.ext)

    answer = await commit(cell, builder, hub)

    assert answer["result"] == "committed"
    # every commit brings the tags to the cell's block, changed or not
    assert writes[TAG] == [("UWB_BLOCK_MS", 20)]
    assert writes[A0][:3] == [
        ("UWB_INIT2_MAC", 0),
        ("UWB_BLOCK_MS", 20),
        ("UWB_REF2_MM", 0),
    ]


async def test_a_commit_brings_in_an_anchor_left_on_one_initiator(cell, builder, hub):
    for system_id in TIERS:
        _store(cell, system_id, "UWB_INIT2_MAC", 7)
        _store(cell, system_id, "UWB_BLOCK_MS", 40)
    await measure(cell, builder, hub)
    # 203 missed the last apply
    _store(cell, 203, "UWB_INIT2_MAC", 0)
    _store(cell, 203, "UWB_BLOCK_MS", 20)
    writes = _record_writes(cell.ext)

    answer = await commit(cell, builder, hub)

    assert answer["result"] == "committed", answer["reason"]
    assert writes[TAG] == [("UWB_BLOCK_MS", 40)]
    assert writes[203][:2] == [("UWB_BLOCK_MS", 40), ("UWB_INIT2_MAC", 7)]


async def test_a_commit_reads_a0s_b_when_its_reply_was_lost(cell, builder, hub):
    await measure(cell, builder, hub)
    forget(cell, A0, "UWB_INIT2_MAC")
    writes = _record_writes(cell.ext)

    answer = await commit(cell, builder, hub)

    assert answer["result"] == "committed", answer["reason"]
    assert "UWB_INIT2_MAC" in cell.devices[A0].read_requests
    assert ("UWB_INIT2_MAC", 7) in writes[A0]


async def test_a_commit_waits_for_a0s_parameters(cell, builder, hub):
    await measure(cell, builder, hub)
    # the parameter list has not completed: A0 may yet turn out to have B
    mute(cell, A0, "UWB_INIT2_MAC")
    writes = _record_writes(cell.ext)

    answer = await commit(cell, builder, hub)

    assert (answer["result"], answer["reason"]) == (
        "refused",
        "A0's parameters are not read yet",
    )
    assert writes == {}


async def test_going_back_to_one_initiator_clears_b_before_the_block(
    cell, builder, hub
):
    for system_id in TIERS:
        _store(cell, system_id, "UWB_INIT2_MAC", 7)
        _store(cell, system_id, "UWB_BLOCK_MS", 40)
    await measure(cell, builder, hub)
    await request(cell, builder, hub, "initiators", b=None)
    writes = _record_writes(cell.ext)

    answer = await commit(cell, builder, hub)

    assert answer["result"] == "committed"
    assert writes[TAG] == [("UWB_BLOCK_MS", 20)]
    assert writes[A0][:2] == [("UWB_INIT2_MAC", 0), ("UWB_BLOCK_MS", 20)]


async def test_the_operator_may_choose_any_other_anchor_as_b(cell, builder, hub):
    await measure(cell, builder, hub)
    revision = cell.ext._survey.revision

    answer = await request(cell, builder, hub, "initiators", b=205)

    assert answer["result"] == "selected"
    initiators = answer["survey"]["initiators"]
    assert (initiators["a"], initiators["b"], initiators["overridden"]) == (
        A0,
        205,
        True,
    )
    # 205 stands on 201's stand
    assert [w["code"] for w in initiators["warnings"]] == ["initiators-close"]
    assert answer["survey"]["revision"] > revision

    refused = await request(cell, builder, hub, "initiators", b=A0)
    assert (refused["result"], refused["reason"]) == (
        "refused",
        "B must be another anchor than A",
    )
    stale = await request(cell, builder, hub, "initiators", b=B, revision=revision)
    assert (stale["result"], stale["reason"]) == ("refused", "stale")


async def test_a_new_fit_keeps_the_operators_b(cell, builder, hub):
    await measure(cell, builder, hub)
    await request(cell, builder, hub, "initiators", b=205)

    answer = await request(cell, builder, hub, "fit")

    assert answer["result"] == "fitted"
    initiators = answer["survey"]["initiators"]
    assert (initiators["b"], initiators["overridden"]) == (205, True)


async def test_a_tag_that_refuses_the_block_stops_the_commit(cell, builder, hub):
    await measure(cell, builder, hub)
    cell.devices[TAG].set_result = PARAM_ACK_FAILED
    writes = _record_writes(cell.ext)

    answer = await commit(cell, builder, hub)

    assert answer["result"] == "incomplete"
    results = answer["survey"]["commit"]["results"]
    assert results[str(TAG)]["written"] == "failed"
    assert all(results[str(s)]["written"] == "failed" for s in TIERS)
    assert set(writes) == {TAG}
    assert answer["survey"]["state"] == "ready"


async def test_an_anchor_that_refuses_b_keeps_its_position(cell, builder, hub):
    await measure(cell, builder, hub)
    refusing = cell.devices[203]
    handle = refusing.handle

    def refuse_init2(data):
        if b"UWB_INIT2_MAC" in data:
            refusing.set_result = PARAM_ACK_FAILED
            try:
                return handle(data)
            finally:
                refusing.set_result = 0
        return handle(data)

    refusing.handle = refuse_init2
    writes = _record_writes(cell.ext)

    answer = await commit(cell, builder, hub)

    assert answer["result"] == "incomplete"
    entry = answer["survey"]["commit"]["results"]["203"]
    assert entry["written"] == "failed"
    assert "refused UWB_INIT2_MAC=7" in entry["detail"]
    assert "UWB_LOC" not in [name for name, _ in writes[203]]


async def test_choosing_b_again_after_a0_refused_it_keeps_the_rate(cell, builder, hub):
    await measure(cell, builder, hub)
    a0 = cell.devices[A0]
    handle = a0.handle
    refused = []

    def refuse_init2_once(data):
        if b"UWB_INIT2_MAC" in data and not refused:
            refused.append(True)
            a0.set_result = PARAM_ACK_FAILED
            try:
                return handle(data)
            finally:
                a0.set_result = 0
        return handle(data)

    a0.handle = refuse_init2_once
    answer = await commit(cell, builder, hub)
    assert answer["result"] == "incomplete"

    await request(cell, builder, hub, "initiators", b=B)
    writes = _record_writes(cell.ext)
    answer = await commit(cell, builder, hub)

    assert answer["result"] == "committed", answer["reason"]
    assert ("UWB_BLOCK_MS", 40) in writes[A0]
    assert ("UWB_BLOCK_MS", 80) not in writes[A0]


async def test_firmware_without_b_commits_the_positions_only(
    dialect, nursery, autojump_clock, builder, hub
):
    cell = await survey_cell(dialect, nursery, TIERS)
    state = await measure(cell, builder, hub)
    initiators = state["initiators"]
    assert (initiators["supported"], initiators["b"]) == (False, None)
    assert initiators["recommended"]["b"] == B

    refused = await request(cell, builder, hub, "initiators", b=B)
    assert (refused["result"], refused["reason"]) == (
        "refused",
        "The anchors' firmware has one initiator",
    )
    writes = _record_writes(cell.ext)
    answer = await commit(cell, builder, hub)

    assert answer["result"] == "committed"
    assert {name for entries in writes.values() for name, _ in entries} == {"UWB_LOC"}


async def test_the_lock_names_the_initiators_power(cell, builder, hub):
    await cell.report(ids=[A0], pwrin=1.0, soc=64.0)
    body = await _lock(cell.ext, builder, hub)
    entry = next(w for w in body["warnings"] if w["code"] == "time-ref-on-battery")
    assert entry["device"] == A0
    assert "runs on battery (64 %)" in entry["detail"]


async def test_the_lock_warns_of_b_on_a_low_battery(cell, builder, hub):
    _store(cell, A0, "UWB_INIT2_MAC", 7)
    await cell.report(ids=[B], lowbat=1.0)
    body = await _lock(cell.ext, builder, hub)
    assert [
        (w["code"], w["device"])
        for w in body["warnings"]
        if w["code"] == "initiator-battery"
    ] == [("initiator-battery", B)]


async def test_the_lock_warns_of_a_spare_round(cell, builder, hub):
    _store(cell, A0, "UWB_BLOCK_MS", 30)
    body = await _lock(cell.ext, builder, hub)
    assert "spare-round" in [w["code"] for w in body["warnings"]]


async def test_a_third_round_in_a_cell_with_b_is_no_spare_round(cell, builder, hub):
    # a tag listens to two rounds at most: the third is no empty round to it
    for system_id in TIERS:
        _store(cell, system_id, "UWB_INIT2_MAC", 7)
        _store(cell, system_id, "UWB_BLOCK_MS", 40)
    body = await _lock(cell.ext, builder, hub)
    assert "spare-round" not in [w["code"] for w in body["warnings"]]


async def test_the_lock_names_b_while_it_is_offline(cell, builder, hub):
    for system_id in TIERS:
        _store(cell, system_id, "UWB_INIT2_MAC", 7)
        _store(cell, system_id, "UWB_BLOCK_MS", 24)
    cell.lose(B)
    settings = cell.ext._inf_body(time.monotonic())["cellSettings"]
    assert settings["secondInitiator"] == B

    _store(cell, A0, "UWB_INIT2_MAC", 99)
    body = await _lock(cell.ext, builder, hub)
    entry = next(w for w in body["warnings"] if w["code"] == "b-unknown")
    assert (entry["device"], entry["detail"]) == (
        A0,
        "RTLS anchor A0: B is UWB_MAC 99, which no known anchor has",
    )


async def test_the_lock_warns_of_an_anchor_that_stores_another_b(cell, builder, hub):
    for system_id in TIERS:
        _store(cell, system_id, "UWB_INIT2_MAC", 7)
    _store(cell, 203, "UWB_INIT2_MAC", 5)
    body = await _lock(cell.ext, builder, hub)
    assert [
        (w["device"], w["detail"]) for w in body["warnings"] if w["code"] == "b-differs"
    ] == [(203, "RTLS anchor A2 stores B as UWB_MAC 5, A0 7")]


async def test_the_lock_warns_of_an_anchor_that_does_not_hear_b(
    cell, builder, hub, monkeypatch
):
    monkeypatch.setattr(initiators, "_SDK_RDEV2", True)
    for system_id in TIERS:
        _store(cell, system_id, "UWB_INIT2_MAC", 7)
    _store(cell, 203, "UWB_REF2_MM", 5000, "uint32")
    await cell.report(ids=[203])
    body = await _lock(cell.ext, builder, hub)
    assert [
        (w["device"], w["detail"])
        for w in body["warnings"]
        if w["code"] == "b-not-heard"
    ] == [(203, "RTLS anchor A2 does not hear B")]

    await cell.report(ids=[203], rdev2=0.01)
    body = await _lock(cell.ext, builder, hub)
    assert "b-not-heard" not in [w["code"] for w in body["warnings"]]


async def test_the_range_check_against_b_warns(cell, builder, hub):
    await cell.report(ids=[203], rdev2=0.12)
    body = await _lock(cell.ext, builder, hub)
    entry = next(w for w in body["warnings"] if w["code"] == "range-deviation")
    assert entry["detail"] == (
        "RTLS anchor A2 is 12 cm farther from the second initiator than when surveyed"
    )
    survey = cell.ext._inf_body(time.monotonic())["survey"]
    assert survey["rangeDeviation"] == [203]


async def test_a_cell_with_b_reads_its_rate_per_round(cell, builder, hub):
    for system_id in TIERS:
        _store(cell, system_id, "UWB_INIT2_MAC", 7)
        _store(cell, system_id, "UWB_BLOCK_MS", 40)
    settings = cell.ext._inf_body(time.monotonic())["cellSettings"]
    assert (settings["rateHz"], settings["blockMs"], settings["secondInitiator"]) == (
        50,
        40,
        B,
    )

    writes = _record_writes(cell.ext)
    await _request(cell.ext, builder, hub, rateHz=83)
    assert writes[TAG] == [("UWB_BLOCK_MS", 24)]


def test_a_block_that_does_not_split_into_its_rounds_runs_no_preset():
    params = {"UWB_BLOCK_MS": 25, "UWB_INIT2_MAC": 7}
    assert "UWB_BLOCK_MS" not in per_round(params)
    assert per_round({**params, "UWB_BLOCK_MS": 24})["UWB_BLOCK_MS"] == 12


async def test_a_new_session_reads_the_block_and_b_again(cell):
    import trio

    for system_id in TIERS:
        set_fake_param(cell.devices[system_id], "UWB_INIT2_MAC", 7, "uint16")
        set_fake_param(cell.devices[system_id], "UWB_BLOCK_MS", 24, "uint16")
        set_fake_param(cell.devices[system_id], "UWB_REF2_MM", 2000, "uint32")
    # written past this server: its cache still has the old cell
    settings = cell.ext._inf_body(time.monotonic())["cellSettings"]
    assert (settings["blockMs"], settings["secondInitiator"]) == (20, None)

    await cell.report(cellcfg=4242.0)
    await trio.sleep(1)
    settings = cell.ext._inf_body(time.monotonic())["cellSettings"]
    assert (settings["rateHz"], settings["blockMs"], settings["secondInitiator"]) == (
        83,
        24,
        B,
    )
    cached = cell.ext._protocol.devices[203].params["UWB_REF2_MM"]
    assert int.from_bytes(cached, "little") == 2000


@pytest.mark.parametrize("name", ["UWB_BLOCK_MS", "UWB_INIT2_MAC"])
async def test_a_block_or_b_read_back_is_pushed(cell, name):
    # not left for the next refresh, 10 s later
    cell.ext._inf_pending = False
    cell.ext._on_param_cached(name)
    assert cell.ext._inf_pending
