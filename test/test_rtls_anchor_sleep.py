"""X-RTLS-SLEEP on anchors (rtls/anchor_sleep.py): the SLEEP write's
acknowledgement is the answer, and ``sleeping`` in X-RTLS-INF comes from the
anchor's ``powerState`` only."""

import time

import pytest
import trio
from rtls_support import (
    DEVICE_SYSID,
    FakeDevice,
    StubApp,
    discover,
    make_message,
    set_fake_param,
)
from rtlslink.dialect import load_dialect
from rtlslink.protocol import ANCHOR_POWER_STATES, PARAM_ACK_FAILED, RtlsProtocol

from flockwave.server.ext.rtls.extension import RtlsExtension
from flockwave.server.message_hub import MessageHub
from flockwave.server.model.builders import FlockwaveMessageBuilder

#: pwrst code per power state name
POWER_CODES = {name: code for code, name in ANCHOR_POWER_STATES.items()}


@pytest.fixture(scope="module")
def dialect():
    return load_dialect()


@pytest.fixture
def hub():
    return MessageHub()


@pytest.fixture
def builder():
    return FlockwaveMessageBuilder()


class FakeAnchor(FakeDevice):
    """An anchor in power state ``power`` that refuses SLEEP writes with
    PARAM_ACK_FAILED when ``refuse`` is set, like the firmware's write gate."""

    def __init__(self, dialect, power="operating", *, refuse=False):
        super().__init__(dialect)
        set_fake_param(self, "UWB_ROLE", 3, "uint8")
        self.power = power
        self.set_result = PARAM_ACK_FAILED if refuse else 0

    @property
    def sleeping(self) -> bool:
        return self.power in ("standby", "asleep", "off")

    async def report(self, ext, **stats: float) -> None:
        """A heartbeat and the health stats, pwrst first."""
        stats = {"pwrst": float(POWER_CODES[self.power]), **stats}
        for packet in (
            self.heartbeat(),
            *(self.named_value_float(name, value) for name, value in stats.items()),
        ):
            await ext._process_datagram(packet, self.address, time.monotonic())


async def _extension(dialect, anchor, **stats):
    ext = RtlsExtension()
    ext._protocol = RtlsProtocol(dialect, targets=[anchor.address])
    ext.app = StubApp()

    async def fake_send(payload, address):
        for reply in anchor.handle(payload):
            await ext._process_datagram(reply, anchor.address, time.monotonic())

    ext._send = fake_send
    await discover(ext, anchor)
    await anchor.report(ext, **stats)
    return ext


async def _sleep(ext, builder, hub, sleeping, **body):
    response = await ext._handle_RTLS_SLEEP(
        make_message(
            builder,
            {"type": "X-RTLS-SLEEP", "ids": [DEVICE_SYSID], "sleeping": sleeping}
            | body,
        ),
        None,
        hub,
    )
    return response.body["result"][str(DEVICE_SYSID)]


@pytest.mark.parametrize(
    ("power", "sleeping", "detail"),
    [("operating", True, "sleep accepted"), ("asleep", False, "wake accepted")],
)
async def test_an_accepted_write_answers_from_the_ack(
    dialect, builder, hub, power, sleeping, detail
):
    """The ack is the answer: no wait for the transition, no SLEEP readback."""
    anchor = FakeAnchor(dialect, power)
    ext = await _extension(dialect, anchor)
    anchor.read_requests.clear()

    with trio.fail_after(1):
        entry = await _sleep(ext, builder, hub, sleeping)

    assert entry == {
        "requested": sleeping,
        "accepted": True,
        "sleeping": None,
        "detail": detail,
    }
    assert anchor.params["SLEEP"][0] == bytes([int(sleeping)])
    assert "SLEEP" not in anchor.read_requests


@pytest.mark.parametrize(
    ("power", "sleeping", "stats", "detail"),
    [
        ("preview", True, {}, "sleep refused by the anchor in its preview state"),
        ("operating", False, {}, "wake refused by the anchor in its operating state"),
        (
            "asleep",
            False,
            {"pwrin": 1, "vbat": 3.25, "lowbat": 1},
            "wake refused by the anchor: its pack is low or has no fresh "
            "voltage reading (last 3.25 V)",
        ),
        (
            "asleep",
            False,
            {"pwrin": 1},
            "wake refused by the anchor: its pack is low or has no fresh "
            "voltage reading",
        ),
        # the pack cannot be the reason: on PoE (a second wake while the
        # first one's reboot is pending), or a healthy pack
        (
            "standby",
            False,
            {"pwrin": 5, "vbat": 4.10},
            "wake refused by the anchor in its standby state",
        ),
        (
            "asleep",
            False,
            {"pwrin": 1, "vbat": 4.10, "lowbat": 0},
            "wake refused by the anchor in its asleep state",
        ),
        (
            "off",
            False,
            {},
            "refused: the anchor is off; only its button starts it again",
        ),
    ],
)
async def test_a_refusal_in_the_ack_says_why(
    dialect, builder, hub, power, sleeping, stats, detail
):
    anchor = FakeAnchor(dialect, power, refuse=True)
    ext = await _extension(dialect, anchor, **stats)

    entry = await _sleep(ext, builder, hub, sleeping)

    assert entry == {
        "requested": sleeping,
        "accepted": False,
        "sleeping": None,
        "detail": detail,
    }


async def test_another_rejection_reports_its_code(dialect, builder, hub):
    anchor = FakeAnchor(dialect)
    anchor.set_result = 1  # PARAM_ACK_VALUE_UNSUPPORTED
    ext = await _extension(dialect, anchor)

    entry = await _sleep(ext, builder, hub, True)

    assert entry["accepted"] is False
    assert entry["detail"] == "parameter write rejected (code 1)"


async def test_an_unanswered_write_times_out(dialect, builder, hub):
    anchor = FakeAnchor(dialect)
    ext = await _extension(dialect, anchor)
    anchor.respond_to_set = False

    entry = await _sleep(ext, builder, hub, True, timeout=0.2)

    assert entry["accepted"] is False
    assert entry["detail"] == f"Timeout while waiting for device {DEVICE_SYSID}"


async def test_anchor_without_sleep_mode(dialect, builder, hub):
    # an anchor without a power path has no SLEEP parameter: say so instead
    # of reporting its refusal
    anchor = FakeAnchor(dialect)
    del anchor.params["SLEEP"]
    ext = await _extension(dialect, anchor)

    entry = await _sleep(ext, builder, hub, True)

    assert entry == {
        "requested": True,
        "accepted": False,
        "sleeping": None,
        "detail": "the anchor has no sleep mode (no SLEEP parameter)",
    }


@pytest.mark.parametrize(
    ("power", "asleep"),
    [("asleep", True), ("standby", False), ("off", False), ("operating", False)],
)
async def test_inf_sleeping_comes_from_the_power_state(dialect, power, asleep):
    """An anchor in standby or off heartbeats STANDBY like an asleep one:
    only its powerState says it is asleep."""
    anchor = FakeAnchor(dialect, power)
    ext = await _extension(dialect, anchor)

    assert ext._inf_status(time.monotonic())[str(DEVICE_SYSID)]["sleeping"] is asleep


async def test_falling_asleep_in_place_pushes_inf(dialect):
    """Standby and asleep heartbeat the same STANDBY: the powerState change
    alone must push X-RTLS-INF, not the 10 s refresh."""
    anchor = FakeAnchor(dialect, "standby")
    ext = await _extension(dialect, anchor)
    ext._inf_pending = False
    await anchor.report(ext)
    assert ext._inf_pending is False

    anchor.power = "asleep"
    await anchor.report(ext)

    assert ext._inf_pending is True
    assert ext._inf_status(time.monotonic())[str(DEVICE_SYSID)]["sleeping"] is True


async def test_an_expired_write_is_never_sent(dialect, builder, hub):
    """A second request queued behind the first one's parameter write lock
    for longer than its timeout times out without sending its write."""
    anchor = FakeAnchor(dialect, "standby")
    ext = await _extension(dialect, anchor)
    lock = ext._param_write_locks.setdefault((DEVICE_SYSID, "SLEEP"), trio.Lock())
    writes = []
    parser = dialect.MAVLink(None)
    handle = anchor.handle

    def recording(payload):
        writes.extend(
            m
            for m in parser.parse_buffer(payload) or []
            if m.get_type() == "PARAM_EXT_SET"
        )
        return handle(payload)

    anchor.handle = recording
    with trio.fail_after(1):
        async with lock:
            entry = await _sleep(ext, builder, hub, False, timeout=0.05)

    assert entry["accepted"] is False
    assert entry["detail"] == f"Timeout while waiting for device {DEVICE_SYSID}"
    assert writes == []


async def test_inf_anchor_without_power_state_is_not_asleep(dialect):
    anchor = FakeAnchor(dialect, "standby")
    ext = await _extension(dialect, anchor)
    del ext._stats[DEVICE_SYSID]["powerState"]

    assert ext._inf_status(time.monotonic())[str(DEVICE_SYSID)]["sleeping"] is False


async def test_role_unknown_is_not_commanded(dialect, builder, hub):
    """A device whose UWB_ROLE is neither cached nor read in time is not
    treated as a tag: an anchor's ack would read as a verified wake."""
    anchor = FakeAnchor(dialect, "asleep")
    anchor.respond_to_list = False
    anchor.respond_to_read = False
    ext = await _extension(dialect, anchor)

    entry = await _sleep(ext, builder, hub, False, timeout=0.2)

    assert entry == {
        "requested": False,
        "accepted": False,
        "sleeping": None,
        "detail": f"Device {DEVICE_SYSID}: role unknown (UWB_ROLE not read); "
        "not commanded",
    }
    assert anchor.params["SLEEP"][0] == bytes([0])  # nothing was written


async def test_wake_retries_missing_requests(dialect, builder, hub, autojump_clock):
    anchor = FakeAnchor(dialect, "asleep")
    ext = await _extension(dialect, anchor)
    send = ext._send
    attempts = []

    async def lose_first_two(payload, address):
        assert address == anchor.address
        attempts.append(trio.current_time())
        if len(attempts) == 3:
            await send(payload, address)

    ext._send = lose_first_two
    result = await _sleep(ext, builder, hub, False)

    assert result["accepted"]
    assert result["sleeping"] is None
    assert [t - attempts[0] for t in attempts] == [0, 1.5, 3]


@pytest.mark.parametrize(
    ("sleeping", "timeout", "attempts"),
    [(False, None, 10), (False, 60, 10), (False, 2, 2), (True, None, 1)],
)
async def test_only_wake_retries_and_respects_the_write_deadline(
    dialect, builder, hub, autojump_clock, sleeping, timeout, attempts
):
    anchor = FakeAnchor(dialect, "operating" if sleeping else "asleep")
    ext = await _extension(dialect, anchor)
    sends = []

    async def lose_all(payload, address):
        sends.append(trio.current_time())

    ext._send = lose_all
    body = {} if timeout is None else {"timeout": timeout}
    result = await _sleep(ext, builder, hub, sleeping, **body)

    assert not result["accepted"]
    assert len(sends) == attempts
    assert sends[-1] - sends[0] < min(timeout or 15, 15)


@pytest.mark.parametrize("reply_to_retry", [True, False])
async def test_wake_can_be_confirmed_despite_a_lost_ack(
    dialect, builder, hub, autojump_clock, reply_to_retry
):
    anchor = FakeAnchor(dialect, "standby")
    ext = await _extension(dialect, anchor)
    send = ext._send

    async def lose_acceptance(payload, address):
        if anchor.power == "standby":
            anchor.handle(payload)
            anchor.power = "operating"
            anchor.set_result = PARAM_ACK_FAILED
            await anchor.report(ext)
        elif reply_to_retry:
            await send(payload, address)

    ext._send = lose_acceptance
    entry = await _sleep(ext, builder, hub, False)

    assert entry["accepted"]
    assert entry["detail"] == "wake confirmed by operating state"
    assert entry["sleeping"] is None


async def test_operating_before_the_request_does_not_confirm_a_timeout(
    dialect, builder, hub, autojump_clock
):
    anchor = FakeAnchor(dialect, "operating")
    ext = await _extension(dialect, anchor)
    anchor.respond_to_set = False

    assert not (await _sleep(ext, builder, hub, False))["accepted"]


@pytest.mark.parametrize("final_state", ["operating", "asleep"])
async def test_retry_refusal_can_precede_the_first_health_report(
    dialect, builder, hub, autojump_clock, nursery, final_state
):
    """The first start worked but its ACK was lost. After reboot, a second
    start can be refused before the ground sees the new power state."""
    anchor = FakeAnchor(dialect, "asleep")
    ext = await _extension(dialect, anchor)
    send = ext._send
    attempts = 0

    async def report_after_rejoin():
        await trio.sleep(1)
        anchor.power = final_state
        await anchor.report(ext)

    async def rejoin(payload, address):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            anchor.handle(payload)
            ext._stats[DEVICE_SYSID]["stale"] = True
        else:
            anchor.set_result = PARAM_ACK_FAILED
            await send(payload, address)
            nursery.start_soon(report_after_rejoin)

    ext._send = rejoin
    result = await _sleep(ext, builder, hub, False)

    assert result["accepted"] is (final_state == "operating")
    assert attempts == 2


async def test_lost_wake_ack_can_be_confirmed_after_the_last_retry(
    dialect, builder, hub, autojump_clock, nursery
):
    """The radio comes back after the write deadline. No more writes
    should be sent while waiting for the first operating report."""
    anchor = FakeAnchor(dialect, "asleep")
    ext = await _extension(dialect, anchor)
    sends = []

    async def lose_all(payload, address):
        sends.append(trio.current_time())

    async def delayed_report():
        await trio.sleep(17)
        anchor.power = "operating"
        await anchor.report(ext)

    ext._send = lose_all
    nursery.start_soon(delayed_report)
    result = await _sleep(ext, builder, hub, False)

    assert result["accepted"]
    assert len(sends) == 10
    assert sends[-1] - sends[0] < 15
