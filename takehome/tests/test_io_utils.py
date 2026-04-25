"""Atomic write + JSONL read primitives (spec 2.1 crash-consistency)."""

from __future__ import annotations

import os
from pathlib import Path
from unittest import mock

import pytest

from interop_sync.io_utils import atomic_write_text, read_jsonl


def test_atomic_write_creates_parent_dirs(tmp_path: Path):
    target = tmp_path / "deeply" / "nested" / "file.txt"
    atomic_write_text(target, "hello")
    assert target.read_text() == "hello"


def test_atomic_write_replaces_existing_file(tmp_path: Path):
    target = tmp_path / "file.txt"
    target.write_text("old")
    atomic_write_text(target, "new")
    assert target.read_text() == "new"


def test_atomic_write_leaves_no_temp_files_on_success(tmp_path: Path):
    target = tmp_path / "file.txt"
    atomic_write_text(target, "content")
    siblings = [p.name for p in tmp_path.iterdir() if p.name != target.name]
    assert siblings == []


def test_atomic_write_cleans_up_temp_on_error(tmp_path: Path):
    target = tmp_path / "file.txt"
    with mock.patch("interop_sync.io_utils.os.replace", side_effect=OSError("boom")):
        with pytest.raises(OSError):
            atomic_write_text(target, "content")
    # Final file does not exist; no leaked temp files in the directory.
    assert not target.exists()
    assert list(tmp_path.iterdir()) == []


def test_read_jsonl_returns_empty_list_when_missing(tmp_path: Path):
    assert read_jsonl(tmp_path / "absent.jsonl") == []


def test_read_jsonl_skips_blank_lines(tmp_path: Path):
    target = tmp_path / "f.jsonl"
    target.write_text('{"a":1}\n\n{"b":2}\n')
    assert read_jsonl(target) == [{"a": 1}, {"b": 2}]


def test_atomic_write_calls_fsync(tmp_path: Path):
    target = tmp_path / "file.txt"
    with mock.patch("interop_sync.io_utils.os.fsync") as fsync_mock:
        atomic_write_text(target, "content")
    assert fsync_mock.call_count == 1
    # Argument must be a real fd, i.e. an int.
    assert isinstance(fsync_mock.call_args.args[0], int)
