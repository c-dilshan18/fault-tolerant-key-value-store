"""Durable Raft state on disk, so a restarted node keeps its term, vote and log."""
import json
import os
import struct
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
    """

    def __init__(self, data_dir: str):
        os.makedirs(data_dir, exist_ok=True)
        self._meta_path = os.path.join(data_dir, "meta.json")
        self._log_path = os.path.join(data_dir, "raft.log")
        # _offsets[i] is the byte where the record of entry i + 1 starts, so
        # the last saved index is len(_offsets).
        self._offsets = []
        self._log_size = 0
        # Find the end of an existing log now, so that append_entries() is
        # correct even if it is called before load().
        self._load_log()

    def load(self) -> tuple:
        term, voted_for = self._load_meta()
        return term, voted_for, self._load_log()

    def save_term_and_vote(self, term: int, voted_for: Optional[str]) -> None:
        # Never write to meta.json directly: a crash halfway would leave a
        # broken file. os.replace swaps the files in one step, so meta.json
        # always holds either the old term and vote or the new ones.
        tmp_path = self._meta_path + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump({"term": term, "voted_for": voted_for}, f)
            f.flush()  # Python's buffer -> operating system
            os.fsync(f.fileno())  # operating system -> disk
        os.replace(tmp_path, self._meta_path)

    def append_entries(self, entries: list) -> None:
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
            f.flush()
            os.fsync(f.fileno())  # once per call, not once per entry
        self._offsets += offsets
        self._log_size += len(records)

    def truncate_from(self, index: int) -> None:
        raise NotImplementedError("truncating the log is not implemented yet")

    def _load_meta(self) -> tuple:
        try:
            with open(self._meta_path, encoding="utf-8") as f:
                meta = json.load(f)
        except FileNotFoundError:
            return 0, None  # fresh node: nothing saved yet
        return meta["term"], meta["voted_for"]

    def _load_log(self) -> list:
        """Read every record, and set _offsets and _log_size to match."""
        try:
            with open(self._log_path, "rb") as f:
                log = f.read()
        except FileNotFoundError:
            log = b""  # fresh node: nothing saved yet

        entries = []
        offsets = []
        position = 0
        while position < len(log):
            header = log[position:position + HEADER.size]
            if len(header) < HEADER.size:
                raise ValueError(f"damaged log record at byte {position}")
            length, crc = HEADER.unpack(header)
            data_start = position + HEADER.size
            data = log[data_start:data_start + length]
            if len(data) < length or zlib.crc32(data) != crc:
                raise ValueError(f"damaged log record at byte {position}")
            entries.append(kv_pb2.LogEntry.FromString(data))
            offsets.append(position)
            position = data_start + length

        self._offsets = offsets
        self._log_size = position
        return entries
