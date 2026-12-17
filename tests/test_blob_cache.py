"""Tests for the local blob materialization cache (no database needed)."""

from ZODB.utils import p64
from zodb_pgjsonb.blob_cache import LocalBlobCache

import os
import pytest
import threading


OID = p64(1)
TID = p64(2)


class TestLocalBlobCachePut:
    def test_concurrent_get_never_returns_a_partially_written_blob(self, tmp_path):
        """Regression for #151: get() returned the cache path while put()
        was still copying, so ZODB exports declared a truncated blob size."""
        blob_size = 50 * 1024 * 1024
        source = tmp_path / "source"
        source.write_bytes(bytes(blob_size))
        cache = LocalBlobCache(str(tmp_path / "cache"))
        put_failed = threading.Event()
        seen = []

        def reader():
            while not seen and not put_failed.is_set():
                path = cache.get(OID, TID)
                if path:
                    seen.append(os.stat(path).st_size)

        thread = threading.Thread(target=reader)
        thread.start()
        try:
            cache.put(OID, TID, str(source))
        except BaseException:
            put_failed.set()
            raise
        finally:
            thread.join()

        assert seen == [blob_size], (
            "get() returned the blob while put() was still writing it: "
            f"saw {seen[0]} of {blob_size} bytes"
        )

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
