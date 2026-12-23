"""Tests for FileStorage. Opening a second FileStorage on the same folder
stands in for a node restart."""
import os

import pytest

from role3_fault.storage import FileStorage


def test_fresh_folder_is_created_and_empty(tmp_path):
    data_dir = tmp_path / "new" / "data"
    storage = FileStorage(str(data_dir))
    assert data_dir.is_dir()
    assert storage.load() == (0, None, [])


def test_term_and_vote_survive_restart(tmp_path):
    FileStorage(str(tmp_path)).save_term_and_vote(3, "node2")
    assert FileStorage(str(tmp_path)).load() == (3, "node2", [])


def test_saving_twice_keeps_the_latest(tmp_path):
    storage = FileStorage(str(tmp_path))
    storage.save_term_and_vote(3, "node2")
    storage.save_term_and_vote(4, None)  # new term, no vote yet
    assert FileStorage(str(tmp_path)).load() == (4, None, [])


def test_crash_before_replace_keeps_the_old_state(tmp_path, monkeypatch):
    storage = FileStorage(str(tmp_path))
    storage.save_term_and_vote(3, "node2")

    def crash(src, dst):
        raise OSError("simulated crash")

    with monkeypatch.context() as patch:
        patch.setattr(os, "replace", crash)
        with pytest.raises(OSError, match="simulated crash"):
            storage.save_term_and_vote(4, "node5")

    # The new values only reached meta.json.tmp, which load() ignores.
    restarted = FileStorage(str(tmp_path))
    assert restarted.load() == (3, "node2", [])

    # The leftover temporary file does not get in the way of the next save.
    restarted.save_term_and_vote(5, "node1")
    assert FileStorage(str(tmp_path)).load() == (5, "node1", [])
