"""Geofence upload over a lossy link: a lost or late packet must neither fail
the upload nor let it report success while the drone holds another fence."""

from types import SimpleNamespace

import trio
from flockwave.gps.vectors import GPSCoordinate
from pytest import fixture, raises

from flockwave.server.ext.mavlink.enums import MAVMissionResult as Result
from flockwave.server.ext.mavlink.errors import MissionAcknowledgmentError
from flockwave.server.ext.mavlink.geofence import (
    FENCE_UPLOAD_ATTEMPTS,
    GeofenceManager,
)
from flockwave.server.model.geofence import GeofencePolygon

RECEIVE_TIMEOUT = 8
"""The drone cancels an upload after this many seconds without a new item."""


def polygon(num_points: int, lat: float = 41.0) -> GeofencePolygon:
    points = [GPSCoordinate(lat=lat, lon=2 + i / 1000) for i in range(num_points)]
    return GeofencePolygon(points=points, is_inclusion=True)


def latitudes(fence) -> list[float]:
    return [item["x"] / 1e7 for item in fence]


class FakeDrone:
    """The drone side of ArduPilot's fence upload. Messages named in ``lost``
    are dropped, in either direction, each entry once."""

    def __init__(self, nursery, *, lost=(), refuse_with=None):
        self.lost = list(lost)
        self.refuse_with = refuse_with
        self.fence = None
        self.items = []
        self.count = None
        self.counts_seen = 0
        self.last_item_at = 0.0
        self._tx, self._rx = trio.open_memory_channel(100)
        nursery.start_soon(self._update)

    async def send(self, message, *, wait_for_one_of):
        if message is not None and not self._is_lost(message[0]):
            self._receive(message[0], message[1])
        async for name, fields in self._rx:
            for key, (expected, _) in wait_for_one_of.items():
                if name == expected:
                    return key, SimpleNamespace(**fields)

    def reply(self, name, **fields):
        if not self._is_lost(name):
            self._tx.send_nowait((name, fields))

    def _is_lost(self, name) -> bool:
        if name in self.lost:
            self.lost.remove(name)
            return True
        return False

    def _request(self):
        self.reply("MISSION_REQUEST", seq=len(self.items))

    def _receive(self, name, fields):
        if name == "MISSION_COUNT":
            self.counts_seen += 1
            if self.refuse_with is not None:
                self.reply("MISSION_ACK", type=self.refuse_with)
                return
            self.expect_items(fields["count"])
            self._request()
        elif self.count is None:
            self.reply("MISSION_ACK", type=Result.ERROR)
        elif fields["seq"] != len(self.items):
            self.reply("MISSION_ACK", type=Result.INVALID_SEQUENCE)
        else:
            self.items.append(fields)
            self.last_item_at = trio.current_time()
            if len(self.items) < self.count:
                self._request()
            else:
                self.fence, self.count = self.items, None
                self.reply("MISSION_ACK", type=Result.ACCEPTED)

    def expect_items(self, count, received=()):
        self.count, self.items = count, list(received)
        self.last_item_at = trio.current_time()

    async def _update(self):
        while True:
            await trio.sleep(1)
            if self.count is None:
                continue
            if trio.current_time() - self.last_item_at > RECEIVE_TIMEOUT:
                self.count = None
                self.reply("MISSION_ACK", type=Result.OPERATION_CANCELLED)
            else:
                self._request()


@fixture
def make_drone(nursery):
    return lambda **kwds: FakeDrone(nursery, **kwds)


async def upload(drone, area):
    await GeofenceManager(drone.send).set_geofence_areas([area])


async def test_lost_requests_and_items_are_repeated(make_drone, autojump_clock):
    drone = make_drone(
        lost=["MISSION_COUNT", "MISSION_REQUEST", "MISSION_ITEM_INT", "MISSION_REQUEST"]
    )
    await upload(drone, polygon(4))
    assert len(drone.fence) == 4


async def test_lost_final_ack_does_not_fail_the_upload(make_drone, autojump_clock):
    drone = make_drone(lost=["MISSION_ACK"])
    await upload(drone, polygon(4))
    assert len(drone.fence) == 4
    assert drone.count is None


async def test_upload_cancelled_by_the_drone_starts_again(make_drone, autojump_clock):
    drone = make_drone()
    drone.reply("MISSION_ACK", type=Result.OPERATION_CANCELLED)
    await upload(drone, polygon(4))
    assert len(drone.fence) == 4


async def test_repeated_cancellation_names_the_reason(make_drone, autojump_clock):
    drone = make_drone(refuse_with=Result.OPERATION_CANCELLED)
    with raises(RuntimeError, match="cancelled by UAV"):
        await upload(drone, polygon(4))
    assert drone.counts_seen == FENCE_UPLOAD_ATTEMPTS


async def test_a_refused_fence_is_not_sent_again(make_drone, autojump_clock):
    drone = make_drone(refuse_with=Result.NO_SPACE)
    with raises(RuntimeError, match="No space left"):
        await upload(drone, polygon(4))
    assert drone.counts_seen == 1

    drone = make_drone(refuse_with=Result.DENIED)
    with raises(MissionAcknowledgmentError):
        await upload(drone, polygon(4))
    assert drone.counts_seen == 1


async def test_silent_drone_fails_the_upload(make_drone, autojump_clock):
    drone = make_drone(lost=["MISSION_COUNT"] * 1000)
    with raises(trio.TooSlowError):
        await upload(drone, polygon(4))
    assert drone.fence is None


async def test_late_final_ack_of_an_earlier_upload_is_not_success(
    make_drone, autojump_clock
):
    drone = make_drone()
    drone.reply("MISSION_ACK", type=Result.ACCEPTED)
    await upload(drone, polygon(4))
    assert drone.fence is not None and len(drone.fence) == 4
    assert drone.count is None


async def test_items_of_an_abandoned_upload_are_not_mixed_in(
    make_drone, autojump_clock
):
    # Another fence with as many points was abandoned after two items, and the
    # announcement of the new one gets lost
    drone = make_drone(lost=["MISSION_COUNT"])
    drone.expect_items(4, received=[{"x": int(10e7)}, {"x": int(10e7)}])
    await upload(drone, polygon(4, lat=41))
    assert latitudes(drone.fence) == [41] * 4


async def test_abandoned_upload_of_another_length(make_drone, autojump_clock):
    for abandoned in (2, 6):
        drone = make_drone(lost=["MISSION_COUNT"])
        drone.expect_items(abandoned)
        await upload(drone, polygon(4, lat=41))
        assert latitudes(drone.fence) == [41] * 4
