"""Tests for the drone's show slot: the MAVFTP write of `/axio/show.bin` and
the firmware version check (AxioStack#89, decision 1).
"""

from contextlib import asynccontextmanager
from pathlib import Path

from pytest import mark, raises
from trio import sleep

from flockwave.server.ext.mavlink.ftp import (
    MAVFTPErrorCode,
    OperationNotAcknowledgedError,
)
from flockwave.server.ext.mavlink.show_slot import (
    LEGACY_SHOW_PATH,
    SHOW_SLOT_PATH,
    ShowUploadRefusedError,
    check_show_slot_version,
    write_show_slot,
)
from flockwave.server.model.commands import Progress
from flockwave.server.show.utils import crc32_mavftp

VECTORS = Path(__file__).parent / "fixtures" / "gdm-vectors"
FLAT = (VECTORS / "flat-single" / "d01.gdmb").read_bytes()


class FakeFTP:
    """Records MAVFTP operations against an in-memory file system."""

    def __init__(self, files: dict[str, bytes] | None = None):
        self.files = dict(files or {})
        self.calls: list[tuple] = []

    async def mkdir(self, path, parents=False, exist_ok=False):
        self.calls.append(("mkdir", path))

    async def crc32(self, path):
        self.calls.append(("crc32", path))
        if path not in self.files:
            raise OperationNotAcknowledgedError(MAVFTPErrorCode.FILE_NOT_FOUND)
        return crc32_mavftp(self.files[path])

    @asynccontextmanager
    async def put_gen(self, data, remote_path):
        self.calls.append(("put", remote_path))
        yield self._write(data, remote_path)

    async def _write(self, data, remote_path):
        for percentage in range(101):
            yield Progress(percentage=percentage)
            await sleep(0.1)
        self.files[remote_path] = bytes(data)

    async def rm(self, path):
        self.calls.append(("rm", path))
        if path not in self.files:
            raise OperationNotAcknowledgedError(MAVFTPErrorCode.FILE_NOT_FOUND)
        del self.files[path]


async def write(ftp, data) -> list[Progress]:
    return [progress async for progress in write_show_slot(ftp, data)]


async def test_write_overwrites_slot_and_removes_legacy_file(autojump_clock):
    ftp = FakeFTP({SHOW_SLOT_PATH: b"old show", LEGACY_SHOW_PATH: b"older show"})
    await write(ftp, FLAT)

    assert ftp.files == {SHOW_SLOT_PATH: FLAT}
    assert ftp.calls == [
        ("crc32", SHOW_SLOT_PATH),
        ("rm", LEGACY_SHOW_PATH),
        ("mkdir", "/axio"),
        ("put", SHOW_SLOT_PATH),
    ]


async def test_write_without_previous_show(autojump_clock):
    ftp = FakeFTP()
    await write(ftp, FLAT)
    assert ftp.files == {SHOW_SLOT_PATH: FLAT}


async def test_write_goes_on_when_the_legacy_file_cannot_be_removed(autojump_clock):
    class ProtectedFTP(FakeFTP):
        async def rm(self, path):
            self.calls.append(("rm", path))
            raise OperationNotAcknowledgedError(MAVFTPErrorCode.FILE_PROTECTED)

    ftp = ProtectedFTP({LEGACY_SHOW_PATH: b"older show"})
    await write(ftp, FLAT)

    assert ftp.files == {LEGACY_SHOW_PATH: b"older show", SHOW_SLOT_PATH: FLAT}


async def test_write_propagates_crc_failure_of_put():
    class CorruptingFTP(FakeFTP):
        async def _write(self, data, remote_path):
            yield Progress(percentage=0)
            raise RuntimeError("CRC mismatch, expected 0000ABCD, got 00001234")

    with raises(RuntimeError, match="CRC mismatch"):
        await write(CorruptingFTP(), FLAT)


async def test_a_slot_that_already_holds_the_show_is_not_written_again():
    ftp = FakeFTP({SHOW_SLOT_PATH: FLAT})
    await write(ftp, FLAT)
    assert ftp.calls == [("crc32", SHOW_SLOT_PATH)]


async def test_progress_is_reported_at_most_once_per_second(autojump_clock):
    # The fake write takes ten seconds and reports every percent
    updates = await write(FakeFTP(), FLAT)
    assert 9 <= len(updates) <= 11


def test_show_slot_version_1_is_accepted():
    check_show_slot_version(1)
    check_show_slot_version(1.0)


def test_missing_show_slot_version_means_firmware_too_old():
    with raises(ShowUploadRefusedError, match="firmware is too old") as info:
        check_show_slot_version(None)
    assert info.value.code == "E_SHOW_SLOT_UNSUPPORTED"
    assert str(info.value).startswith("E_SHOW_SLOT_UNSUPPORTED: ")


@mark.parametrize("version", [0, 2, 1.5])
def test_other_show_slot_versions_are_refused(version):
    with raises(ShowUploadRefusedError, match="show slot version") as info:
        check_show_slot_version(version)
    assert info.value.code == "E_SHOW_SLOT_UNSUPPORTED"
