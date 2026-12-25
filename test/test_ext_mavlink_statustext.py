from types import SimpleNamespace

import trio
from flockwave.protocols.mavlink.dialects.v20 import ardupilotmega as mavlink
from pytest import fixture

from flockwave.server.ext.mavlink.autopilots import ArduPilotWithSkybrush
from flockwave.server.ext.mavlink.driver import REFUSAL_REASON_WAIT
from flockwave.server.ext.mavlink.statustext import (
    StatusTextAssembler,
    StatusTextManager,
)


class FakeClock:
    """Clock that returns a manually adjustable timestamp, in seconds."""

    def __init__(self):
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


@fixture
def clock() -> FakeClock:
    return FakeClock()


@fixture
def assembler(clock: FakeClock) -> StatusTextAssembler:
    return StatusTextAssembler(timeout=1.0, clock=clock)


def make_message(
    text: str, *, id: int = 0, chunk_seq: int = 0, severity: int = 6, system_id=1
):
    mav = mavlink.MAVLink(None, srcSystem=system_id, srcComponent=1)
    msg = mavlink.MAVLink_statustext_message(
        severity, text.encode("utf-8"), id, chunk_seq
    )
    return mav.decode(bytearray(msg.pack(mav)))


def split(text: str, *, id: int, severity: int = 6):
    """Splits a text into chunks like the firmware does. When the length of
    the text is a multiple of 50, the firmware sends an extra all-null chunk
    to mark the end of the message.
    """
    chunks = [text[i : i + 50] for i in range(0, len(text), 50)]
    if len(text) % 50 == 0:
        chunks.append("")
    return [
        make_message(chunk, id=id, chunk_seq=seq, severity=severity)
        for seq, chunk in enumerate(chunks)
    ]


LONG_TEXT = "A" * 50 + "B" * 50 + "C" * 20


def test_single_message(assembler: StatusTextAssembler):
    uav = object()
    result = assembler.add(make_message("hello", severity=3), uav)  # type: ignore
    assert len(result) == 1
    assert result[0].text == "hello"
    assert result[0].severity == 3
    assert result[0].uav is uav


def test_single_chunk_with_nonzero_id(assembler: StatusTextAssembler):
    result = assembler.add(make_message("hello", id=5))
    assert [item.text for item in result] == ["hello"]


def test_chunks_in_order(assembler: StatusTextAssembler):
    first, second, third = split(LONG_TEXT, id=7)
    assert assembler.add(first) == []
    assert assembler.add(second) == []
    result = assembler.add(third)
    assert [item.text for item in result] == [LONG_TEXT]
    assert assembler.flush_expired() == []


def test_chunks_out_of_order(assembler: StatusTextAssembler):
    first, second, third = split(LONG_TEXT, id=7)
    assert assembler.add(third) == []
    assert assembler.add(first) == []
    result = assembler.add(second)
    assert [item.text for item in result] == [LONG_TEXT]


def test_duplicate_chunks_are_ignored(assembler: StatusTextAssembler):
    first, second, third = split(LONG_TEXT, id=7)
    assert assembler.add(first) == []
    assert assembler.add(first) == []
    assert assembler.add(second) == []
    assert [item.text for item in assembler.add(third)] == [LONG_TEXT]


def test_missing_middle_chunk(assembler: StatusTextAssembler, clock: FakeClock):
    first, _, third = split(LONG_TEXT, id=7)
    assert assembler.add(first) == []
    assert assembler.add(third) == []

    clock.now = 0.5
    assert assembler.flush_expired() == []

    clock.now = 1.0
    result = assembler.flush_expired()
    assert [item.text for item in result] == ["A" * 50 + "[...]" + "C" * 20]
    assert assembler.flush_expired() == []


def test_missing_first_chunks(assembler: StatusTextAssembler, clock: FakeClock):
    chunks = split("X" * 150 + "end", id=7)
    assert assembler.add(chunks[2]) == []
    assert assembler.add(chunks[3]) == []

    clock.now = 2
    result = assembler.flush_expired()
    assert [item.text for item in result] == ["[...]" + "X" * 50 + "end"]


def test_missing_last_chunk(assembler: StatusTextAssembler, clock: FakeClock):
    first, second, _ = split(LONG_TEXT, id=7)
    assert assembler.add(first) == []
    assert assembler.add(second) == []

    clock.now = 2
    result = assembler.flush_expired()
    assert [item.text for item in result] == ["A" * 50 + "B" * 50 + "[...]"]


def test_length_is_multiple_of_chunk_size(assembler: StatusTextAssembler):
    text = "A" * 50 + "B" * 50
    first, second, terminator = split(text, id=7)
    assert assembler.add(first) == []
    assert assembler.add(second) == []
    result = assembler.add(terminator)
    assert [item.text for item in result] == [text]
    assert assembler.flush_expired() == []


def test_missing_terminator_chunk(assembler: StatusTextAssembler, clock: FakeClock):
    first, second, _ = split("A" * 50 + "B" * 50, id=7)
    assert assembler.add(first) == []
    assert assembler.add(second) == []

    clock.now = 2
    result = assembler.flush_expired()
    assert [item.text for item in result] == ["A" * 50 + "B" * 50 + "[...]"]


def test_reused_id_flushes_incomplete_message(assembler: StatusTextAssembler):
    first, _, _ = split(LONG_TEXT, id=7)
    assert assembler.add(first) == []

    result = assembler.add(make_message("new message", id=7))
    assert [item.text for item in result] == ["A" * 50 + "[...]", "new message"]


def test_senders_are_kept_apart(assembler: StatusTextAssembler):
    first, second, third = split(LONG_TEXT, id=7)
    other = make_message("Z" * 50, id=7, system_id=2)

    assert assembler.add(first) == []
    assert assembler.add(other) == []
    assert assembler.add(second) == []
    assert [item.text for item in assembler.add(third)] == [LONG_TEXT]


class RecordingUAV:
    """UAV that records what the status text manager tells it."""

    def __init__(self):
        self.id = "1"
        self.driver = SimpleNamespace(log=None)
        self._autopilot = ArduPilotWithSkybrush()
        self.status_texts: list[tuple[str, int]] = []
        self.prearm_failures: list[str] = []
        self.gcs_messages: list[str] = []

    def notify_status_text(self, text: str, severity: int) -> None:
        self.status_texts.append((text, severity))

    def notify_prearm_failure(self, text: str) -> None:
        self.prearm_failures.append(text)

    def send_log_message_to_gcs(self, text: str, severity) -> None:
        self.gcs_messages.append(text)


def make_manager() -> StatusTextManager:
    return StatusTextManager(SimpleNamespace(id="mav", log=None))  # type: ignore


def test_a_chunked_prearm_error_is_reported_once_and_whole():
    manager, uav = make_manager(), RecordingUAV()
    reason = "Show start blocked: " + "the reason is long " * 3

    for chunk in split("PreArm: " + reason, id=7, severity=2):
        manager.handle_message(chunk, uav)  # type: ignore

    assert uav.prearm_failures == [reason]


def test_a_chunked_message_reaches_the_uav_and_the_gcs_once():
    manager, uav = make_manager(), RecordingUAV()

    for chunk in split(LONG_TEXT, id=7, severity=2):
        manager.handle_message(chunk, uav)  # type: ignore

    assert uav.status_texts == [(LONG_TEXT, 2)]
    assert uav.gcs_messages == [LONG_TEXT]


async def test_a_lost_last_chunk_does_not_hide_the_reason_of_a_refusal(
    autojump_clock,
):
    manager, uav = make_manager(), RecordingUAV()
    manager._assembler._clock = trio.current_time
    first, *_ = split("Mode change failed: " + "x" * 60, id=7, severity=4)

    async with trio.open_nursery() as nursery:
        nursery.start_soon(manager.run)
        manager.handle_message(first, uav)  # type: ignore
        await trio.sleep(REFUSAL_REASON_WAIT - 0.01)
        nursery.cancel_scope.cancel()

    [(text, _)] = uav.status_texts
    assert text.startswith("Mode change failed: ")
    assert text.endswith("[...]")
