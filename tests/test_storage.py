"""Tests for FileStorage. Opening a second FileStorage on the same folder
stands in for a node restart."""
import os

import kv_pb2
import pytest

from role3_fault.storage import FileStorage


def make_entries(first, last, term=1):
    """Log entries with indexes first..last, both included."""
    return [
        kv_pb2.LogEntry(
            term=term,
            index=i,
            command=kv_pb2.Command(op="PUT", key=f"key{i}", value=f"value{i}"),
        )
        for i in range(first, last + 1)
    ]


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


def test_entries_survive_restart(tmp_path):
    entries = make_entries(1, 3)
    storage = FileStorage(str(tmp_path))
    storage.save_term_and_vote(1, "node1")
    storage.append_entries(entries)
    assert FileStorage(str(tmp_path)).load() == (1, "node1", entries)


@pytest.mark.parametrize("call_load_first", [True, False])
def test_append_continues_the_log_after_restart(tmp_path, call_load_first):
    FileStorage(str(tmp_path)).append_entries(make_entries(1, 3))
    restarted = FileStorage(str(tmp_path))
    if call_load_first:
        restarted.load()
    restarted.append_entries(make_entries(4, 5, term=2))
    expected = make_entries(1, 3) + make_entries(4, 5, term=2)
    assert FileStorage(str(tmp_path)).load()[2] == expected


@pytest.mark.parametrize("index", [0, 2])
def test_first_entry_must_have_index_1(tmp_path, index):
    storage = FileStorage(str(tmp_path))
    with pytest.raises(ValueError):
        storage.append_entries(make_entries(index, index))
    assert storage.load()[2] == []


@pytest.mark.parametrize("bad_batch", [
    make_entries(5, 5),  # leaves a gap after entry 3
    make_entries(3, 4),  # entry 3 is already saved
    make_entries(4, 4) + make_entries(6, 6),  # gap inside the batch
])
def test_rejected_batch_saves_nothing(tmp_path, bad_batch):
    storage = FileStorage(str(tmp_path))
    storage.append_entries(make_entries(1, 3))
    with pytest.raises(ValueError):
        storage.append_entries(bad_batch)
    assert FileStorage(str(tmp_path)).load()[2] == make_entries(1, 3)


def test_appending_nothing_changes_nothing(tmp_path):
    storage = FileStorage(str(tmp_path))
    storage.append_entries([])
    assert storage.load() == (0, None, [])


def test_one_fsync_per_append_call(tmp_path, monkeypatch):
    storage = FileStorage(str(tmp_path))
    calls = []
    monkeypatch.setattr(os, "fsync", calls.append)
    storage.append_entries(make_entries(1, 10))
    assert len(calls) == 1


def test_failed_append_leaves_nothing_behind(tmp_path, monkeypatch):
    storage = FileStorage(str(tmp_path))
    storage.append_entries(make_entries(1, 1))

    def fail(fd):
        raise OSError("simulated disk error")

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", fail)
        with pytest.raises(OSError, match="simulated disk error"):
            storage.append_entries(make_entries(2, 4))

    # The failed entries 2-4 must not come back behind the new entry 2.
    storage.append_entries(make_entries(2, 2, term=2))
    expected = make_entries(1, 1) + make_entries(2, 2, term=2)
    assert FileStorage(str(tmp_path)).load()[2] == expected


def test_damaged_record_is_never_returned_as_data(tmp_path):
    FileStorage(str(tmp_path)).append_entries(make_entries(1, 3))
    log_path = tmp_path / "raft.log"
    log = bytearray(log_path.read_bytes())
    log[-1] ^= 0xFF  # flip the last byte of the last record
    log_path.write_bytes(log)
    with pytest.raises(ValueError, match="damaged log record"):
        FileStorage(str(tmp_path))
