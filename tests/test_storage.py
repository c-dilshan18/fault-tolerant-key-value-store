"""Tests for FileStorage. Opening a second FileStorage on the same folder
stands in for a node restart."""
import os
from concurrent.futures import ThreadPoolExecutor

import kv_pb2
import pytest

from role3_fault.storage import FileStorage


@pytest.fixture(autouse=True)
def default_fsync(monkeypatch):
    """Ignore a STORAGE_FSYNC set in the developer's terminal."""
    monkeypatch.delenv("STORAGE_FSYNC", raising=False)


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


def assert_recovers(data_dir, last_index):
    """A restart keeps entries 1..last_index, and appending works again."""
    kept = make_entries(1, last_index)
    restarted = FileStorage(str(data_dir))
    assert restarted.load()[2] == kept

    new = make_entries(last_index + 1, last_index + 2, term=2)
    restarted.append_entries(new)
    assert FileStorage(str(data_dir)).load()[2] == kept + new


def test_record_cut_at_any_byte_is_dropped(tmp_path):
    log_path = tmp_path / "raft.log"
    storage = FileStorage(str(tmp_path))
    storage.append_entries(make_entries(1, 3))
    complete = log_path.read_bytes()
    storage.append_entries(make_entries(4, 4))
    record = log_path.read_bytes()[len(complete):]

    # Covers a cut inside the header and a cut inside the data.
    for cut in range(1, len(record)):
        log_path.write_bytes(complete + record[:cut])
        assert_recovers(tmp_path, last_index=3)


@pytest.mark.parametrize("position", [
    0,  # length
    4,  # CRC32
    8,  # first byte of the data
    -1,  # last byte of the data
])
def test_corrupt_last_record_is_dropped(tmp_path, position):
    log_path = tmp_path / "raft.log"
    storage = FileStorage(str(tmp_path))
    storage.append_entries(make_entries(1, 2))
    complete = log_path.read_bytes()
    storage.append_entries(make_entries(3, 3))
    record = bytearray(log_path.read_bytes()[len(complete):])
    record[position] ^= 0xFF
    log_path.write_bytes(complete + record)
    assert_recovers(tmp_path, last_index=2)


def test_zero_bytes_at_the_end_are_dropped(tmp_path):
    FileStorage(str(tmp_path)).append_entries(make_entries(1, 3))
    with open(tmp_path / "raft.log", "ab") as f:
        f.write(bytes(64))
    assert_recovers(tmp_path, last_index=3)


def test_damaged_only_record_gives_an_empty_log(tmp_path):
    (tmp_path / "raft.log").write_bytes(b"\x00\x00")
    assert_recovers(tmp_path, last_index=0)


def test_damaged_part_is_cut_from_the_file(tmp_path):
    log_path = tmp_path / "raft.log"
    FileStorage(str(tmp_path)).append_entries(make_entries(1, 3))
    complete = log_path.read_bytes()
    log_path.write_bytes(complete + b"half a record")
    FileStorage(str(tmp_path)).load()
    assert log_path.read_bytes() == complete


def test_truncate_from_deletes_the_entry_and_all_after_it(tmp_path):
    storage = FileStorage(str(tmp_path))
    storage.append_entries(make_entries(1, 5))
    storage.truncate_from(3)
    assert FileStorage(str(tmp_path)).load()[2] == make_entries(1, 2)

    # The same object continues at index 3, with entries of a newer term.
    storage.append_entries(make_entries(3, 4, term=2))
    expected = make_entries(1, 2) + make_entries(3, 4, term=2)
    assert FileStorage(str(tmp_path)).load()[2] == expected


def test_truncate_from_works_after_restart(tmp_path):
    FileStorage(str(tmp_path)).append_entries(make_entries(1, 5))
    FileStorage(str(tmp_path)).truncate_from(5)
    assert FileStorage(str(tmp_path)).load()[2] == make_entries(1, 4)


def test_truncate_from_1_empties_the_log(tmp_path):
    storage = FileStorage(str(tmp_path))
    storage.append_entries(make_entries(1, 5))
    storage.truncate_from(1)
    assert FileStorage(str(tmp_path)).load()[2] == []
    storage.append_entries(make_entries(1, 1, term=2))
    assert FileStorage(str(tmp_path)).load()[2] == make_entries(1, 1, term=2)


def test_truncate_from_after_the_last_entry_does_nothing(tmp_path):
    storage = FileStorage(str(tmp_path))
    storage.truncate_from(1)  # empty log, no file yet
    storage.append_entries(make_entries(1, 3))
    storage.truncate_from(4)
    assert FileStorage(str(tmp_path)).load()[2] == make_entries(1, 3)


@pytest.mark.parametrize("index", [0, -1])
def test_truncate_from_rejects_index_below_1(tmp_path, index):
    storage = FileStorage(str(tmp_path))
    storage.append_entries(make_entries(1, 3))
    with pytest.raises(ValueError):
        storage.truncate_from(index)
    assert FileStorage(str(tmp_path)).load()[2] == make_entries(1, 3)


@pytest.mark.parametrize("failing_call", ["open", "fsync"])
def test_append_is_safe_after_a_failed_truncate(tmp_path, monkeypatch, failing_call):
    storage = FileStorage(str(tmp_path))
    storage.append_entries(make_entries(1, 5))

    def fail(*args):
        raise OSError("simulated disk error")

    with monkeypatch.context() as patch:
        if failing_call == "open":  # fails before the file is cut
            patch.setattr("builtins.open", fail)
        else:  # fails after the file is cut
            patch.setattr(os, "fsync", fail)
        with pytest.raises(OSError, match="simulated disk error"):
            storage.truncate_from(3)

    storage.append_entries(make_entries(3, 3, term=2))
    expected = make_entries(1, 2) + make_entries(3, 3, term=2)
    assert FileStorage(str(tmp_path)).load()[2] == expected


def test_threads_can_save_and_append_at_the_same_time(tmp_path):
    storage = FileStorage(str(tmp_path))
    entries = make_entries(1, 20)

    def save(first_term):
        for term in range(first_term, first_term + 10):
            storage.save_term_and_vote(term, f"voted-in-{term}")

    def append():
        for entry in entries:
            storage.append_entries([entry])

    with ThreadPoolExecutor(max_workers=5) as pool:
        jobs = [pool.submit(save, first_term) for first_term in (1, 11, 21, 31)]
        jobs.append(pool.submit(append))
        for job in jobs:
            job.result()  # raises here if the thread failed

    term, voted_for, loaded = FileStorage(str(tmp_path)).load()
    assert 1 <= term <= 40
    assert voted_for == f"voted-in-{term}"  # the pair was never mixed
    assert loaded == entries


@pytest.mark.parametrize("value, expect_fsync", [
    (None, True),  # not set: the default
    ("true", True),
    ("false", False),
    ("False", False),
    ("flase", True),  # a typo must not turn durability off
])
def test_storage_fsync_setting(tmp_path, monkeypatch, value, expect_fsync):
    if value is not None:
        monkeypatch.setenv("STORAGE_FSYNC", value)
    calls = []
    monkeypatch.setattr(os, "fsync", calls.append)

    storage = FileStorage(str(tmp_path))
    storage.save_term_and_vote(2, "node3")
    storage.append_entries(make_entries(1, 3))
    storage.truncate_from(3)

    assert len(calls) == (3 if expect_fsync else 0)
    # The data is saved either way.
    assert FileStorage(str(tmp_path)).load() == (2, "node3", make_entries(1, 2))
