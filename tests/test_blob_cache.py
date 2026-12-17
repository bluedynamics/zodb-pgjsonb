"""Tests for the local blob materialization cache (no database needed)."""

from ZODB.utils import p64
from zodb_pgjsonb.blob_cache import LocalBlobCache

import os
import pytest
import shutil
import tempfile
import time


OID = p64(1)
TID = p64(2)


class TestLocalBlobCachePut:
    def test_get_misses_while_put_is_still_copying(self, tmp_path, monkeypatch):
        """Regression for #151: get() returned the cache path while put()
        was still copying, so ZODB exports declared a truncated blob size."""
        source = tmp_path / "source"
        source.write_bytes(b"complete blob")
        cache = LocalBlobCache(str(tmp_path / "cache"))
        real_copy2 = shutil.copy2
        seen_mid_copy = []

        def copy_and_probe(src, dst):
            with open(dst, "wb") as f:
                f.write(b"comp")  # the destination exists, half written
            seen_mid_copy.append(cache.get(OID, TID))
            return real_copy2(src, dst)

        monkeypatch.setattr(shutil, "copy2", copy_and_probe)

        path = cache.put(OID, TID, str(source))

        assert seen_mid_copy == [None], (
            "get() returned the blob while put() was still writing it"
        )
        assert cache.get(OID, TID) == path, "the finished blob is not cached"

    def test_put_leaves_only_the_blob_file_in_the_cache_directory(self, tmp_path):
        data = b"blob data"
        source = tmp_path / "source"
        source.write_bytes(data)
        cache = LocalBlobCache(str(tmp_path / "cache"))

        path = cache.put(OID, TID, str(source))

        assert os.listdir(os.path.dirname(path)) == [os.path.basename(path)], (
            "put() left a temporary file next to the cached blob"
        )
        with open(path, "rb") as f:
            assert f.read() == data, "cached blob content differs"

    def test_failed_put_removes_its_partial_file(self, tmp_path):
        cache = LocalBlobCache(str(tmp_path / "cache"))

        with pytest.raises(FileNotFoundError):
            cache.put(OID, TID, str(tmp_path / "missing"))

        leftovers = [p for p in (tmp_path / "cache").rglob("*") if p.is_file()]
        assert leftovers == [], f"a failed put() left files in the cache: {leftovers}"

    def test_put_returns_when_its_entry_is_evicted_right_after_the_rename(
        self, tmp_path, monkeypatch
    ):
        """A cleanup that is already running may evict the new entry before
        put() returns.  put() must not read the size from the final path."""
        source = tmp_path / "source"
        source.write_bytes(b"blob data")
        cache = LocalBlobCache(str(tmp_path / "cache"))
        real_replace = os.replace

        def replace_then_evict(src, dst):
            real_replace(src, dst)
            os.remove(dst)  # what a concurrent cleanup does

        monkeypatch.setattr(os, "replace", replace_then_evict)

        path = cache.put(OID, TID, str(source))

        assert path == str(tmp_path / "cache" / "1" / "2.blob")

    def test_put_survives_cleanup_removing_its_still_empty_directory(
        self, tmp_path, monkeypatch
    ):
        """Cleanup removes a directory it has emptied.  That can hit the
        directory put() has just created and not yet written a file into."""
        source = tmp_path / "source"
        source.write_bytes(b"blob data")
        cache = LocalBlobCache(str(tmp_path / "cache"))
        real_mkstemp = tempfile.mkstemp
        directories = []

        def mkstemp_after_cleanup(*args, **kwargs):
            if not directories:
                os.rmdir(kwargs["dir"])  # what a concurrent cleanup does
            directories.append(kwargs["dir"])
            return real_mkstemp(*args, **kwargs)

        monkeypatch.setattr(tempfile, "mkstemp", mkstemp_after_cleanup)

        path = cache.put(OID, TID, str(source))

        with open(path, "rb") as f:
            assert f.read() == b"blob data"

    def test_put_gives_up_when_its_directory_keeps_disappearing(
        self, tmp_path, monkeypatch
    ):
        source = tmp_path / "source"
        source.write_bytes(b"blob data")
        cache = LocalBlobCache(str(tmp_path / "cache"))
        real_mkstemp = tempfile.mkstemp
        attempts = []

        def mkstemp_in_removed_directory(*args, **kwargs):
            attempts.append(kwargs["dir"])
            assert len(attempts) <= 10, "put() retries without bound"
            os.rmdir(kwargs["dir"])
            return real_mkstemp(*args, **kwargs)

        monkeypatch.setattr(tempfile, "mkstemp", mkstemp_in_removed_directory)

        with pytest.raises(FileNotFoundError):
            cache.put(OID, TID, str(source))


class TestLocalBlobCacheCleanup:
    """A worker killed inside put() leaves its ``.partial`` file behind."""

    @staticmethod
    def _run_cleanup(cache):
        cache.notify_loaded(cache.max_size)  # enough to start a cleanup run
        cache.wait_for_cleanup()

    def test_cleanup_removes_a_partial_file_abandoned_by_a_killed_worker(
        self, tmp_path, monkeypatch
    ):
        cache_dir = tmp_path / "cache"
        cache = LocalBlobCache(str(cache_dir))
        abandoned = cache_dir / "1" / "tmpdead0001.partial"
        abandoned.parent.mkdir()
        abandoned.write_bytes(b"half a blob")
        a_day_later = time.time() + 24 * 3600
        monkeypatch.setattr(time, "time", lambda: a_day_later)

        self._run_cleanup(cache)

        assert not abandoned.exists(), "the abandoned .partial file was kept"
        assert list(cache_dir.iterdir()) == [], "its emptied directory was kept"

    def test_cleanup_keeps_a_partial_file_that_is_still_being_written(self, tmp_path):
        cache_dir = tmp_path / "cache"
        cache = LocalBlobCache(str(cache_dir))
        in_flight = cache_dir / "1" / "tmplive0001.partial"
        in_flight.parent.mkdir()
        in_flight.write_bytes(b"half a blob")
        # copy2() ends by giving the file the mtime of its source, so an old
        # mtime says nothing about how long ago the file was written.
        os.utime(in_flight, (1, 1))

        self._run_cleanup(cache)

        assert in_flight.exists(), "cleanup removed a file put() is still writing"

    def test_cleanup_still_evicts_when_put_renames_its_partial_file_away(
        self, tmp_path, monkeypatch
    ):
        """A put() that finishes while the cleanup walks the cache takes its
        ``.partial`` file away between the directory listing and the stat."""
        cache_dir = tmp_path / "cache"
        cache = LocalBlobCache(str(cache_dir), max_size=10)
        in_flight = cache_dir / "1" / "tmplive0001.partial"
        in_flight.parent.mkdir()
        in_flight.write_bytes(b"half a blob")
        oversized = cache_dir / "5" / "2.blob"
        oversized.parent.mkdir()
        oversized.write_bytes(b"more than ten bytes")
        real_walk = os.walk

        def walk_while_put_finishes(top):
            for dirpath, dirnames, filenames in real_walk(top):
                if in_flight.name in filenames:
                    in_flight.unlink()  # listed, then renamed away by put()
                yield dirpath, dirnames, filenames

        monkeypatch.setattr(os, "walk", walk_while_put_finishes)

        self._run_cleanup(cache)

        assert not oversized.exists(), "the cleanup run stopped before evicting"
