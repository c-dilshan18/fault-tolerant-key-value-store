"""Durable Raft state on disk, so a restarted node keeps its term and vote."""
import json
import os
from typing import Optional

from common.interfaces import Storage


class FileStorage(Storage):
    """Saves Raft state as files in data_dir.

    meta.json holds the current term and vote.
    """

    def __init__(self, data_dir: str):
        os.makedirs(data_dir, exist_ok=True)
        self._meta_path = os.path.join(data_dir, "meta.json")

    def load(self) -> tuple:
        term, voted_for = self._load_meta()
        return term, voted_for, []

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
        raise NotImplementedError("saving log entries is not implemented yet")

    def truncate_from(self, index: int) -> None:
        raise NotImplementedError("truncating the log is not implemented yet")

    def _load_meta(self) -> tuple:
        try:
            with open(self._meta_path, encoding="utf-8") as f:
                meta = json.load(f)
        except FileNotFoundError:
            return 0, None  # fresh node: nothing saved yet
        return meta["term"], meta["voted_for"]
