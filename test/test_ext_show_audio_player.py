import hashlib
from base64 import b64encode
from types import SimpleNamespace

import trio
from pytest import approx, fixture, raises
from show_audio_support import EPOCH, encode, log, make_track, run_block

from flockwave.server.ext.show_audio import extension as extension_module
from flockwave.server.ext.show_audio.extension import ShowAudioExtension
from flockwave.server.ext.show_audio.player import (
    OutputTestRefusedError,
    PlaybackCommittedError,
    PlayerState,
    ShowAudioPlayer,
)

# Player (scheduling around the show clock)


class FakeOutput:
    def __init__(self):
        self.streams = []
        self.failures = 0

    async def open(self, session, device):
        if self.failures:
            self.failures -= 1
            raise RuntimeError("device busy")
        stream = SimpleNamespace(
            session=session,
            closed=False,
            description="fake",
            calibrate=lambda: None,
        )

        async def aclose():
            stream.closed = True

        stream.aclose = aclose
        self.streams.append(stream)
        return stream

    @property
    def open_streams(self):
        return [stream for stream in self.streams if not stream.closed]


def wall_clock():
    return EPOCH + trio.current_time()


@fixture
def output():
    return FakeOutput()


@fixture
async def player(output, nursery):
    player = ShowAudioPlayer(
        log=log,
        arm_lead_s=5,
        point_of_no_return_s=lambda: -10,
        open_stream=output.open,
        clock=wall_clock,
    )
    player.set_track(make_track(seconds=30))
    nursery.start_soon(player.run)
    return player


async def sleep_until(seconds: float) -> None:
    await trio.sleep_until(seconds)


async def test_player_arms_ahead_and_follows_reschedules_before_commit(
    player, output, autojump_clock
):
    player.follow(EPOCH + 60)

    await sleep_until(40)
    assert output.streams == []
    player.follow(EPOCH + 70)

    await sleep_until(64.9)
    assert output.streams == []
    assert player.state is PlayerState.IDLE

    await sleep_until(65.1)
    [stream] = output.open_streams
    assert stream.session.sample0_time == EPOCH + 70
    assert player.state is PlayerState.ARMED
    assert player.json["startTime"] == EPOCH + 70


async def test_player_moves_an_armed_start_and_cancels_before_commit(
    output, player, autojump_clock
):
    player._arm_lead_s = 15
    player.follow(EPOCH + 60)

    await sleep_until(46)
    [stream] = output.open_streams
    player.follow(EPOCH + 61)
    await sleep_until(47)
    assert output.open_streams == [stream]
    assert stream.session.sample0_time == EPOCH + 61

    player.follow(None)
    await sleep_until(48)
    assert output.open_streams == []
    assert player.state is PlayerState.IDLE


async def test_player_is_committed_after_the_point_of_no_return(
    output, player, autojump_clock
):
    player.follow(EPOCH + 60)

    await sleep_until(50.5)
    with raises(PlaybackCommittedError):
        player.set_track(None)
    with raises(PlaybackCommittedError):
        player.set_offset_ms(100)

    await sleep_until(55.5)
    [stream] = output.open_streams
    assert stream.session.sample0_time == EPOCH + 60
    assert player.json["startTime"] == EPOCH + 60

    # After T0 a cleared start no longer stops the music
    await sleep_until(60.5)
    player.follow(None)
    await sleep_until(61)
    assert output.open_streams == [stream]

    player.stop()
    await sleep_until(61.5)
    assert output.open_streams == []
    assert player.state is PlayerState.IDLE
    player.set_track(None)


async def test_player_committed_music_ignores_a_moved_start_and_stops_on_abort(
    output, player, autojump_clock
):
    player.follow(EPOCH + 60)
    await sleep_until(55.5)
    [stream] = output.open_streams

    # A moved start cannot reach the committed drones, so it does not move
    # the music either
    player.follow(EPOCH + 120)
    await sleep_until(56)
    assert output.open_streams == [stream]
    assert stream.session.sample0_time == EPOCH + 60
    assert player.json["startTime"] == EPOCH + 60

    # Cleared at T-4 s: the abort, no music
    player.follow(None)
    await sleep_until(56.5)
    assert output.open_streams == []
    assert player.state is PlayerState.IDLE


async def test_player_joins_late_and_stays_stopped_until_rescheduled(
    output, player, autojump_clock
):
    player.follow(EPOCH - 3)
    await sleep_until(0.05)

    [stream] = output.open_streams
    run_block(stream.session, 100, wall=wall_clock())
    assert stream.session.joined_at == approx(3.25, abs=0.01)
    await sleep_until(0.2)
    assert player.state is PlayerState.PLAYING

    player.stop()
    await sleep_until(1)
    assert output.open_streams == []

    player.follow(None)
    player.follow(EPOCH - 3)
    await sleep_until(1.1)
    assert len(output.open_streams) == 1


async def test_player_stop_holds_until_the_start_is_cleared_or_moves_by_1_s(
    output, player, autojump_clock
):
    player.follow(EPOCH - 3)
    await sleep_until(0.05)
    assert len(output.open_streams) == 1

    player.stop()
    await sleep_until(0.2)
    assert output.open_streams == []
    assert player.json["state"] == "stopped"

    player.follow(EPOCH - 3 + 0.004)
    player.follow(EPOCH - 3 - 0.9)
    await sleep_until(0.4)
    assert output.open_streams == []
    assert player.state is PlayerState.STOPPED

    player.follow(EPOCH - 3 + 1.5)
    await sleep_until(0.6)
    assert len(output.open_streams) == 1
    assert player.state is PlayerState.ARMED

    player.stop()
    player.follow(None)
    await sleep_until(0.8)
    assert player.state is PlayerState.IDLE


async def test_player_finishes_the_track(output, player, autojump_clock):
    player.set_track(make_track(seconds=2))
    player.follow(EPOCH + 10)

    await sleep_until(10.1)
    [stream] = output.open_streams
    run_block(stream.session, 100, wall=wall_clock())
    assert stream.session.started

    await sleep_until(13)
    assert output.open_streams == []
    assert player.state is PlayerState.FINISHED

    player.follow(None)
    await sleep_until(13.1)
    assert player.state is PlayerState.IDLE


async def test_player_reports_underflows_and_resyncs(output, player, autojump_clock):
    changes = []
    player.on_change = lambda: changes.append(player.json["underflows"])
    player.follow(EPOCH + 10)

    await sleep_until(10.1)
    [stream] = output.open_streams
    run_block(stream.session, 100, wall=wall_clock())
    run_block(stream.session, 100, wall=wall_clock() + 0.3, underflow=True)
    assert stream.session.resyncs == 1

    await sleep_until(10.5)
    assert player.json["underflows"] == 1
    assert 1 in changes


async def test_player_follows_a_start_set_while_committed_music_played(
    output, player, autojump_clock
):
    player.follow(EPOCH + 1)
    await sleep_until(25)
    player.follow(EPOCH + 60)

    await sleep_until(55.5)
    streams = output.open_streams
    assert len(streams) == 1
    assert streams[0].session.sample0_time == EPOCH + 60


async def test_player_reports_output_errors_and_retries(output, player, autojump_clock):
    output.failures = 1
    player.follow(EPOCH + 10)

    await sleep_until(5.5)
    assert player.state is PlayerState.ERROR
    assert "device busy" in player.json["error"]

    await sleep_until(6.5)
    assert player.state is PlayerState.ARMED
    assert player.json["error"] is None


# Output test


async def test_output_test_plays_the_track_now_and_ends_with_it(
    output, player, autojump_clock
):
    player.set_track(make_track(seconds=2))
    player.test()
    await sleep_until(0.5)
    [stream] = output.open_streams
    assert stream.session.track.samples is player.track.samples
    assert player.json["test"] is True
    assert player.json["startTime"] is None

    run_block(stream.session, 100, wall=wall_clock() + 0.5)
    assert stream.session.joined_at == approx(0.2)
    await sleep_until(0.7)
    assert player.state is PlayerState.PLAYING

    await sleep_until(4)
    assert output.open_streams == []
    assert player.state is PlayerState.IDLE
    assert player.json["test"] is False


async def test_output_test_without_a_track_beeps_left_then_right(
    output, player, autojump_clock
):
    player.set_track(None)
    player.test()
    await sleep_until(0.5)
    [stream] = output.open_streams
    track = stream.session.track
    left, right = track.samples.T
    second = track.sample_rate
    assert left[:second].any() and not right[:second].any()
    assert right[second : 2 * second].any() and not left[second : 2 * second].any()
    assert player.json["track"] is None

    player.stop()
    await sleep_until(1)
    assert output.open_streams == []
    assert player.state is PlayerState.IDLE


async def test_output_test_gives_way_to_a_show_start(output, player, autojump_clock):
    player.test()
    await sleep_until(2)
    [test_stream] = output.open_streams

    player.follow(EPOCH + 60)
    await sleep_until(2.5)
    assert test_stream.closed and output.open_streams == []
    with raises(OutputTestRefusedError):
        player.test()

    await sleep_until(51)
    with raises(PlaybackCommittedError):
        player.test()
    await sleep_until(55.5)
    [stream] = output.open_streams
    assert stream.session.sample0_time == EPOCH + 60


async def test_output_test_is_possible_after_the_show_music_finished(
    output, player, autojump_clock
):
    player.set_track(make_track(seconds=2))
    player.follow(EPOCH + 10)
    await sleep_until(10.1)
    run_block(output.open_streams[0].session, 100, wall=wall_clock())
    await sleep_until(13)

    for start in (13, 20):
        await sleep_until(start)
        player.test()
        await sleep_until(start + 0.5)
        assert len(output.open_streams) == 1
        player.stop()
        await sleep_until(start + 1)
        assert output.open_streams == []
        assert player.state is PlayerState.FINISHED


async def test_output_test_keeps_the_extra_channel_silent(
    output, player, autojump_clock
):
    def create_writer(sample_rate):
        raise AssertionError("a test must not write timecode")

    player.extra_output = SimpleNamespace(
        channel=2, lead_s=10.0, create_writer=create_writer
    )
    player.test()
    await sleep_until(0.5)
    [stream] = output.open_streams
    assert stream.session.channels == 3
    out = run_block(stream.session, 1000, wall=wall_clock() + 0.5)
    assert out[:, 0].any() and not out[:, 2].any()


async def test_show_does_not_take_over_the_stream_of_an_output_test(
    output, player, autojump_clock
):
    player.extra_output = SimpleNamespace(
        channel=2, lead_s=10.0, create_writer=lambda sample_rate: None
    )
    player.test()
    await sleep_until(0.5)
    [test_stream] = output.open_streams

    # Within the arming lead, before the test sounds
    player.follow(EPOCH + 8)
    await sleep_until(0.7)
    [stream] = output.open_streams
    assert test_stream.closed
    assert stream.session.extra is player.extra_output
    assert stream.session.sample0_time == EPOCH + 8


# Message handlers


class FakeHub:
    def acknowledge(self, message, outcome=True, reason=None):
        return {"type": "ACK-ACK"}

    def reject(self, message, reason=None):
        return {"type": "ACK-NAK", "reason": reason}

    def create_response_or_notification(self, body, in_response_to=None):
        return body


@fixture
def extension(output):
    extension = ShowAudioExtension()
    extension.log = log
    extension._player = ShowAudioPlayer(
        log=log, open_stream=output.open, clock=lambda: EPOCH
    )
    return extension


def message(**body):
    return SimpleNamespace(body=body)


async def upload(extension, data: bytes, chunk_size: int, **overrides):
    sha256 = hashlib.sha256(data).hexdigest()
    responses = []
    for offset in range(0, len(data), chunk_size):
        body = {
            "sha256": sha256,
            "name": "show.flac",
            "mediaType": "audio/flac",
            "size": len(data),
            "offset": offset,
            "data": b64encode(data[offset : offset + chunk_size]).decode("ascii"),
        }
        body.update(overrides)
        responses.append(
            await extension._handle_UPLOAD(message(**body), None, FakeHub())
        )
    return responses


async def test_upload_inf_clear(extension):
    hub = FakeHub()
    data = encode(0.5, 8000, "FLAC")

    responses = await upload(extension, data, 1024)
    assert [r.get("result") for r in responses[:-1]] == ["partial"] * (
        len(responses) - 1
    )
    assert responses[-1] == {"type": "X-SHOW-AUDIO-UPLOAD", "result": "loaded"}

    inf = extension._handle_INF(message(), None, hub)
    assert inf["type"] == "X-SHOW-AUDIO-INF"
    assert inf["track"] == {
        "sha256": hashlib.sha256(data).hexdigest(),
        "name": "show.flac",
        "mediaType": "audio/flac",
        "duration": approx(0.5),
    }
    assert inf["state"] == "idle"
    assert inf["startTime"] is None
    assert inf["offsetMs"] == 0

    assert extension._handle_CLEAR(message(), None, hub)["type"] == "ACK-ACK"
    assert extension._handle_INF(message(), None, hub)["track"] is None


async def test_upload_rejects_bad_chunks_and_keeps_the_current_track(extension):
    good = encode(0.5, 8000, "WAV")
    await upload(extension, good, 4096)
    loaded = extension._player.track

    responses = await upload(extension, good, 4096, sha256="0" * 64)
    assert responses[-1]["type"] == "ACK-NAK"

    responses = await upload(extension, b"garbage" * 1000, 4096)
    assert responses[-1]["type"] == "ACK-NAK"

    response = await extension._handle_UPLOAD(
        message(sha256="0" * 64, name="a", mediaType="x", size=10, offset=5, data=""),
        None,
        FakeHub(),
    )
    assert response["type"] == "ACK-NAK"

    assert extension._player.track is loaded


async def test_a_clear_during_the_decode_wins(extension, monkeypatch):
    decoding = trio.Event()
    finish = trio.Event()
    decode = extension_module.decode_track

    def slow_decode(*args, **kwds):
        trio.from_thread.run_sync(decoding.set)
        trio.from_thread.run(finish.wait)
        return decode(*args, **kwds)

    monkeypatch.setattr(extension_module, "decode_track", slow_decode)
    data = encode(0.5, 8000, "WAV")
    responses = []

    async def upload_track():
        responses.extend(await upload(extension, data, len(data)))

    async with trio.open_nursery() as nursery:
        nursery.start_soon(upload_track)
        await decoding.wait()
        assert extension._handle_CLEAR(message(), None, FakeHub())["type"] == "ACK-ACK"
        finish.set()

    assert responses[-1]["type"] == "ACK-NAK"
    assert "Superseded" in responses[-1]["reason"]
    assert extension._player.track is None


async def test_setcfg_and_stop(extension):
    hub = FakeHub()

    assert (
        extension._handle_SETCFG(message(offsetMs=-120), None, hub)["type"] == "ACK-ACK"
    )
    assert extension._handle_INF(message(), None, hub)["offsetMs"] == -120

    for bad in (None, "5", True, 20000, float("nan")):
        assert (
            extension._handle_SETCFG(message(offsetMs=bad), None, hub)["type"]
            == "ACK-NAK"
        )

    assert extension._handle_STOP(message(), None, hub)["type"] == "ACK-ACK"


async def test_changes_are_rejected_while_committed(extension):
    hub = FakeHub()
    await upload(extension, encode(0.5, 8000, "WAV"), 65536)
    extension._player.follow(EPOCH + 5)

    assert extension._handle_CLEAR(message(), None, hub)["type"] == "ACK-NAK"
    assert (
        extension._handle_SETCFG(message(offsetMs=10), None, hub)["type"] == "ACK-NAK"
    )
    responses = await upload(extension, encode(0.25, 8000, "WAV"), 65536)
    assert responses[0]["type"] == "ACK-NAK"
    assert "committed" in responses[0]["reason"]


async def test_output_test_is_rejected_while_a_start_is_set(extension):
    hub = FakeHub()
    assert extension._handle_TEST(message(), None, hub)["type"] == "ACK-ACK"
    assert extension._handle_INF(message(), None, hub)["test"] is True

    extension._player.follow(EPOCH + 60)
    response = extension._handle_TEST(message(), None, hub)
    assert response["type"] == "ACK-NAK"
    assert "show start is set" in response["reason"]
