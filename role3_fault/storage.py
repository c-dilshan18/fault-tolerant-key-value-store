"""Durable Raft state on disk, so a restarted node keeps its term, vote and log."""
import json
import os
import struct
import threading
import zlib
from typing import Optional

import kv_pb2

from common.interfaces import Storage

# Written before each log record: data length, then CRC32 of the data.
# ">II" = two unsigned 4-byte integers, big-endian.
HEADER = struct.Struct(">II")


class FileStorage(Storage):
    """Saves Raft state as files in data_dir.

    meta.json holds the current term and vote.
    raft.log holds the log entries, one record after another. A record is a
    header (length, CRC32) followed by the serialized kv LogEntry.

    Every public method holds one lock, because gRPC runs handlers on several
    threads. Methods starting with _ expect the caller to hold it.
    """

    def __init__(self, data_dir: str):
        os.makedirs(data_dir, exist_ok=True)
        self._meta_path = os.path.join(data_dir, "meta.json")
        self._log_path = os.path.join(data_dir, "raft.log")
        self._lock = threading.Lock()
        # Only "false" turns fsync off, so a typo keeps the safe setting.
        self._fsync = os.environ.get("STORAGE_FSYNC", "true").lower() != "false"
        # _offsets[i] is the byte where the record of entry i + 1 starts, so
        # the last saved index is len(_offsets).
        self._offsets = []
        self._log_size = 0
        # Find the end of an existing log now, so that append_entries() is
        # correct even if it is called before load().
        self._load_log()

    def load(self) -> tuple:
        with self._lock:
            term, voted_for = self._load_meta()
            return term, voted_for, self._load_log()

    def save_term_and_vote(self, term: int, voted_for: Optional[str]) -> None:
        with self._lock:
            # Never write to meta.json directly: a crash halfway would leave a
            # broken file. os.replace swaps the files in one step, so meta.json
            # always holds either the old term and vote or the new ones.
            tmp_path = self._meta_path + ".tmp"
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump({"term": term, "voted_for": voted_for}, f)
                self._sync(f)
            os.replace(tmp_path, self._meta_path)

    def append_entries(self, entries: list) -> None:
        with self._lock:
            # Check and build everything first, so a bad batch writes nothing.
            records = bytearray()
            offsets = []
            next_index = len(self._offsets) + 1
            for expected, entry in enumerate(entries, start=next_index):
                if entry.index != expected:
                    raise ValueError(f"expected log index {expected}, got {entry.index}")
                data = entry.SerializeToString()
                offsets.append(self._log_size + len(records))
                records += HEADER.pack(len(data), zlib.crc32(data)) + data
            if not records:
                return

            with open(self._log_path, "ab") as f:
                # Remove leftovers of an earlier append that failed (disk full,
                # for example). Normally the file already has this size.
                f.truncate(self._log_size)
                f.write(records)
                self._sync(f)  # once per call, not once per entry
            self._offsets += offsets
            self._log_size += len(records)

    def truncate_from(self, index: int) -> None:
        with self._lock:
            if index < 1:
                raise ValueError(f"log indexes start at 1, got {index}")
            if index > len(self._offsets):
                return  # nothing saved there
            # Forget the entries before cutting the file. If the cut fails, the
            # next append_entries() cuts the file at _log_size anyway.
            self._log_size = self._offsets[index - 1]
            del self._offsets[index - 1:]
            self._cut_log(self._log_size)

    def _load_meta(self) -> tuple:
        try:
            with open(self._meta_path, encoding="utf-8") as f:
                meta = json.load(f)
        except FileNotFoundError:
            return 0, None  # fresh node: nothing saved yet
        return meta["term"], meta["voted_for"]

    def _load_log(self) -> list:
        """Read every complete record, and set _offsets and _log_size to match.

        A node killed in the middle of a write leaves a damaged record at the
        end of the file. Reading stops there and the file is cut at that point.
        """
        try:
            with open(self._log_path, "rb") as f:
                log = f.read()
        except FileNotFoundError:
            log = b""  # fresh node: nothing saved yet

        entries = []
        offsets = []
        position = 0
        while position < len(log):
            data_start = position + HEADER.size
            if data_start > len(log):
                break  # header cut short
            length, crc = HEADER.unpack_from(log, position)
            data = log[data_start:data_start + length]
            if len(data) < length or zlib.crc32(data) != crc:
                break  # data cut short or corrupt
            if length == 0:
                break  # zero bytes left by a power loss: CRC32 of b"" is 0
            entries.append(kv_pb2.LogEntry.FromString(data))
            offsets.append(position)
            position = data_start + length

        if position < len(log):
            # Cut the damaged part off, so the next append starts right after
            # the last complete record.
            self._cut_log(position)

        self._offsets = offsets
        self._log_size = position
        return entries

    def _cut_log(self, size: int) -> None:
        """Keep only the first size bytes of the log file."""
        with open(self._log_path, "r+b") as f:
            f.truncate(size)
            self._sync(f)

    def _sync(self, f) -> None:
        """Make everything written to f durable."""
        f.flush()  # Python's buffer -> operating system
        if self._fsync:
            os.fsync(f.fileno())  # operating system -> disk
