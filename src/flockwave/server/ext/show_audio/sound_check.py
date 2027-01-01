"""What the show music player plays to test the audio output outside a show."""

from __future__ import annotations

import numpy as np

from .session import ChannelWriter, ExtraOutput
from .track import AudioTrack

__all__ = ("SilentOutput", "create_test_tone")

SAMPLE_RATE = 48000
FREQUENCY = 440
AMPLITUDE = 0.25
BEEP_S = 0.75
SLOT_S = 1.0
FADE_S = 0.01
ROUNDS = 5


def create_test_tone(channels: int) -> AudioTrack:
    """Creates beeps that go around the channels one at a time, from the first
    (left) on.
    """
    t = np.arange(round(BEEP_S * SAMPLE_RATE)) / SAMPLE_RATE
    envelope = np.clip(np.minimum(t, BEEP_S - t) / FADE_S, 0, 1)
    beep = AMPLITUDE * envelope * np.sin(2 * np.pi * FREQUENCY * t)

    slot = round(SLOT_S * SAMPLE_RATE)
    samples = np.zeros((slot * channels * ROUNDS, channels), dtype=np.float32)
    for i in range(channels * ROUNDS):
        samples[i * slot : i * slot + len(beep), i % channels] = beep

    return AudioTrack(
        sha256="",
        name="Test tone",
        media_type="audio/wav",
        sample_rate=SAMPLE_RATE,
        samples=samples,
    )


class SilentOutput:
    """Stands in for an extra output channel during a test: the stream opens
    with the channels it has in the show, but the extra one stays silent, so
    equipment that follows the timecode does not start.
    """

    lead_s = 0.0

    def __init__(self, output: ExtraOutput):
        self.channel = output.channel

    def create_writer(self, sample_rate: int) -> ChannelWriter:
        return _SilentWriter()


class _SilentWriter:
    def __call__(self, out: np.ndarray, show_time: float) -> None:
        out.fill(0)

    def shift(self, frames: int) -> None:
        pass
