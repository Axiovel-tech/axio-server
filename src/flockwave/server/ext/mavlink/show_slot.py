"""The drone's show slot: the one file that holds the show a drone flies,
whatever its format.

Firmware with the Axio show slot (`SHOW_SLOT_VER = 1`) reads `/axio/show.bin`
only, tells `.skyb` from `.gdmb` by the first bytes and requires a valid CRC
for both. Both show uploads (`__show_upload` and `__gdm_upload`) write the slot
the same way (AxioStack#89, decision 1):

1. refuse if the drone is armed, and check `SHOW_SLOT_VER`;
2. remove the legacy `/collmot/show.skyb`, if the drone lets us;
3. put `/axio/show.bin`, with the CRC read-back;
4. configure the show origin, then reload the show.

Creating the slot file truncates it, so the previous show never survives into
the new one. The removals and the directory creation do not rely on the error
codes of the drone's replies: ArduPilot translates them from a process-wide
errno on ChibiOS, which other threads overwrite, so a missing file can come
back as a generic failure with errno 0 or 34.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager
from typing import Protocol

from trio import current_time

from flockwave.server.errors import FlockwaveError
from flockwave.server.model.commands import Progress, ProgressEvents
from flockwave.server.show.utils import crc32_mavftp as crc32

from .ftp import FTPPath, OperationNotAcknowledgedError

__all__ = (
    "LEGACY_SHOW_PATH",
    "SHOW_SLOT_PATH",
    "SHOW_SLOT_VERSION",
    "SHOW_SLOT_VERSION_PARAMETER",
    "ShowFileTransfer",
    "ShowUploadRefusedError",
    "check_show_slot_version",
    "write_show_slot",
)

SHOW_SLOT_DIRECTORY = "/axio"

SHOW_SLOT_PATH = "/axio/show.bin"
"""The show slot on the vehicle."""

LEGACY_SHOW_PATH = "/collmot/show.skyb"
"""Where `.skyb` shows lived before the show slot; the firmware with the slot
never loads it, so every upload removes it as a courtesy only."""

SHOW_SLOT_VERSION_PARAMETER = "SHOW_SLOT_VER"
"""Parameter with which the firmware advertises the show slot."""

SHOW_SLOT_VERSION = 1
"""The show slot version this server writes."""

PROGRESS_INTERVAL = 1
"""Minimum time between two progress updates of an upload, in seconds. Every
update is a message to the clients, and a whole fleet uploads at once."""


class ShowUploadRefusedError(FlockwaveError):
    """A show upload refused for a reason that retrying cannot fix.

    The message starts with a stable code (`E_ARMED`,
    `E_SHOW_SLOT_UNSUPPORTED`), the same convention as the `.gdmb` validation
    errors. Axio Control treats a server error that starts with an `E_` code
    as permanent and does not retry the upload automatically.
    """

    code: str

    def __init__(self, code: str, message: str):
        super().__init__(f"{code}: {message}")
        self.code = code


class ShowFileTransfer(Protocol):
    """The MAVFTP operations that `write_show_slot()` needs; `MAVFTP`
    provides them.
    """

    async def mkdir(
        self, path: FTPPath, parents: bool = False, exist_ok: bool = False
    ) -> None: ...

    async def crc32(self, path: FTPPath) -> int: ...

    def put_gen(
        self, data: bytes, remote_path: FTPPath
    ) -> AbstractAsyncContextManager[AsyncIterator[Progress]]: ...

    async def rm(self, path: FTPPath) -> None: ...


def check_show_slot_version(version: float | None) -> None:
    """Refuses an upload to a drone whose firmware does not implement the show
    slot this server writes.

    Parameters:
        version: the value of `SHOW_SLOT_VER`, or `None` if the firmware does
            not have the parameter

    Raises:
        ShowUploadRefusedError: if the firmware does not support the slot.
            Uploading anyway would leave the drone with a show it never loads.
    """
    if version is None:
        raise ShowUploadRefusedError(
            "E_SHOW_SLOT_UNSUPPORTED",
            f"This drone's firmware is too old: it has no "
            f"{SHOW_SLOT_VERSION_PARAMETER} parameter and does not load shows "
            f"from {SHOW_SLOT_PATH}; update the firmware.",
        )
    if version != SHOW_SLOT_VERSION:
        raise ShowUploadRefusedError(
            "E_SHOW_SLOT_UNSUPPORTED",
            f"This drone's firmware implements show slot version {version:g} "
            f"({SHOW_SLOT_VERSION_PARAMETER}); this server writes version "
            f"{SHOW_SLOT_VERSION}. Update the firmware or the server.",
        )


async def write_show_slot(ftp: ShowFileTransfer, data: bytes) -> ProgressEvents[None]:
    """Writes a show file (`.skyb` or `.gdmb`) to the drone's show slot.

    `MAVFTP.put_gen()` creates the slot, which truncates the previous show, and
    compares the vehicle's whole-file CRC with the CRC of the bytes sent. Both
    formats carry their CRC in the header, so a match proves that the stored
    file is intact *and* is this show, not a leftover.

    The caller must have checked that the drone is disarmed and supports the
    slot. An interrupted write leaves a partial slot, which the firmware
    rejects by its CRC: the drone then has no show, never a wrong one.

    A slot that already holds these bytes is left alone, so that repeating an
    upload that failed after this step does not send the file again.

    Yields:
        progress updates, at most one per `PROGRESS_INTERVAL`
    """
    try:
        if await ftp.crc32(SHOW_SLOT_PATH) == crc32(data):
            return
    except OperationNotAcknowledgedError:
        pass

    try:
        await ftp.rm(LEGACY_SHOW_PATH)
    except OperationNotAcknowledgedError:
        pass

    # A real failure to create the directory makes the put below fail.
    try:
        await ftp.mkdir(SHOW_SLOT_DIRECTORY, exist_ok=True)
    except OperationNotAcknowledgedError:
        pass

    next_update_at = current_time()
    async with ftp.put_gen(data, SHOW_SLOT_PATH) as events:
        async for progress in events:
            if current_time() >= next_update_at:
                next_update_at = current_time() + PROGRESS_INTERVAL
                yield progress
