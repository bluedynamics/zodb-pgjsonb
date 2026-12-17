"""Tests for ZConfig integration (config.py + component.xml)."""

from tests.conftest import clean_db
from tests.conftest import DSN
from zodb_pgjsonb.storage import PGJsonbStorage

import pytest


class TestDsnValidation:
    def test_empty_dsn_rejected(self):
        """Empty DSN should raise ValueError."""
        from unittest.mock import MagicMock
        from zodb_pgjsonb.config import PGJsonbStorageFactory

        factory = PGJsonbStorageFactory.__new__(PGJsonbStorageFactory)
        factory.config = MagicMock()
        factory.config.dsn = ""
        with pytest.raises(ValueError, match="must not be empty"):
            factory.open()

    def test_invalid_dsn_format_rejected(self):
        """DSN without = or postgresql:// prefix should raise."""
        from unittest.mock import MagicMock
        from zodb_pgjsonb.config import PGJsonbStorageFactory

        factory = PGJsonbStorageFactory.__new__(PGJsonbStorageFactory)
        factory.config = MagicMock()
        factory.config.dsn = "not a valid dsn"
        with pytest.raises(ValueError, match="Invalid DSN format"):
            factory.open()

    def test_keyvalue_dsn_accepted(self):
        """Key=value DSN should pass validation (may fail later on connect)."""
        from unittest.mock import MagicMock
        from zodb_pgjsonb.config import PGJsonbStorageFactory

        factory = PGJsonbStorageFactory.__new__(PGJsonbStorageFactory)
        factory.config = MagicMock()
        factory.config.dsn = "dbname=test host=localhost"
        # Will fail at PGJsonbStorage() creation but should pass DSN validation
        with pytest.raises(Exception) as exc_info:
            factory.open()
        # Should NOT be a ValueError about DSN format
        assert "Invalid DSN format" not in str(exc_info.value)

    def test_uri_dsn_accepted(self):
        """PostgreSQL URI should pass validation."""
        from unittest.mock import MagicMock
        from zodb_pgjsonb.config import PGJsonbStorageFactory

        factory = PGJsonbStorageFactory.__new__(PGJsonbStorageFactory)
        factory.config = MagicMock()
        factory.config.dsn = "postgresql://user:pass@localhost/db"
        with pytest.raises(Exception) as exc_info:
            factory.open()
        assert "Invalid DSN format" not in str(exc_info.value)


@pytest.mark.db
class TestZConfig:
    """Test that ZConfig <pgjsonb> section creates a working storage."""

    def test_zconfig_minimal(self):
        """Minimal ZConfig creates a PGJsonbStorage."""
        import ZODB.config

        clean_db()
        config_text = f"""\
        %import zodb_pgjsonb
        <pgjsonb>
            dsn {DSN}
        </pgjsonb>
        """
        storage = ZODB.config.storageFromString(config_text)
        try:
            assert isinstance(storage, PGJsonbStorage)
            assert storage.getName() == "pgjsonb"
        finally:
            storage.close()

    def test_zconfig_with_name(self):
        """ZConfig with custom name."""
        import ZODB.config

        clean_db()
        config_text = f"""\
        %import zodb_pgjsonb
        <pgjsonb>
            dsn {DSN}
            name my-storage
        </pgjsonb>
        """
        storage = ZODB.config.storageFromString(config_text)
        try:
            assert storage.getName() == "my-storage"
        finally:
            storage.close()

    def test_zconfig_history_preserving(self):
        """ZConfig with history-preserving mode."""
        import ZODB.config

        clean_db()
        config_text = f"""\
        %import zodb_pgjsonb
        <pgjsonb>
            dsn {DSN}
            history-preserving true
        </pgjsonb>
        """
        storage = ZODB.config.storageFromString(config_text)
        try:
            assert isinstance(storage, PGJsonbStorage)
            assert storage._history_preserving is True
        finally:
            storage.close()

    def test_zconfig_pool_settings(self):
        """ZConfig with pool size settings."""
        import ZODB.config

        clean_db()
        config_text = f"""\
        %import zodb_pgjsonb
        <pgjsonb>
            dsn {DSN}
            pool-size 2
            pool-max-size 5
        </pgjsonb>
        """
        storage = ZODB.config.storageFromString(config_text)
        try:
            assert isinstance(storage, PGJsonbStorage)
        finally:
            storage.close()

    def test_zconfig_s3_missing_dependency(self):
        """ZConfig with S3 config when zodb_s3blobs is not installed raises."""
        import sys
        import unittest.mock
        import ZODB.config

        clean_db()
        config_text = f"""\
        %import zodb_pgjsonb
        <pgjsonb>
            dsn {DSN}
            s3-bucket-name test-bucket
        </pgjsonb>
        """
        # Mock zodb_s3blobs as not importable
        with (
            unittest.mock.patch.dict(
                sys.modules,
                {
                    "zodb_s3blobs": None,
                    "zodb_s3blobs.cache": None,
                    "zodb_s3blobs.s3client": None,
                },
            ),
            pytest.raises(ImportError, match="S3 blob storage requires"),
        ):
            ZODB.config.storageFromString(config_text)

    def test_zconfig_s3_happy_path(self):
        """ZConfig with S3 config creates storage with S3 client + cache."""
        import types
        import unittest.mock
        import ZODB.config

        clean_db()
        config_text = f"""\
        %import zodb_pgjsonb
        <pgjsonb>
            dsn {DSN}
            s3-bucket-name my-bucket
            s3-prefix blobs/
            s3-endpoint-url http://localhost:9000
            s3-region us-east-1
            s3-access-key TESTKEY
            s3-secret-key TESTSECRET
            s3-use-ssl false
            blob-cache-dir /tmp/test-blob-cache
            blob-cache-size 512MB
        </pgjsonb>
        """
        mock_s3_client_cls = unittest.mock.MagicMock()
        mock_blob_cache_cls = unittest.mock.MagicMock()

        # Create fake modules with the expected classes
        fake_s3client = types.ModuleType("zodb_s3blobs.s3client")
        fake_s3client.S3Client = mock_s3_client_cls
        fake_cache = types.ModuleType("zodb_s3blobs.cache")
        fake_cache.S3BlobCache = mock_blob_cache_cls
        fake_pkg = types.ModuleType("zodb_s3blobs")

        import sys

        with unittest.mock.patch.dict(
            sys.modules,
            {
                "zodb_s3blobs": fake_pkg,
                "zodb_s3blobs.s3client": fake_s3client,
                "zodb_s3blobs.cache": fake_cache,
            },
        ):
            storage = ZODB.config.storageFromString(config_text)
            try:
                assert isinstance(storage, PGJsonbStorage)
                mock_s3_client_cls.assert_called_once_with(
                    bucket_name="my-bucket",
                    prefix="blobs/",
                    endpoint_url="http://localhost:9000",
                    region_name="us-east-1",
                    aws_access_key_id="TESTKEY",
                    aws_secret_access_key="TESTSECRET",
                    use_ssl=False,
                )
                mock_blob_cache_cls.assert_called_once_with(
                    cache_dir="/tmp/test-blob-cache",
                    max_size=512 * 1024 * 1024,
                )
            finally:
                storage.close()

    def _open_with_fake_s3(self, extra_lines=""):
        """Open a <pgjsonb> storage with S3 and return the S3Client mock."""
        import sys
        import types
        import unittest.mock
        import ZODB.config

        clean_db()
        config_text = f"""\
        %import zodb_pgjsonb
        <pgjsonb>
            dsn {DSN}
            s3-bucket-name my-bucket
            {extra_lines}
        </pgjsonb>
        """
        mock_s3_client_cls = unittest.mock.MagicMock()
        fake_s3client = types.ModuleType("zodb_s3blobs.s3client")
        fake_s3client.S3Client = mock_s3_client_cls
        fake_cache = types.ModuleType("zodb_s3blobs.cache")
        fake_cache.S3BlobCache = unittest.mock.MagicMock()
        with unittest.mock.patch.dict(
            sys.modules,
            {
                "zodb_s3blobs": types.ModuleType("zodb_s3blobs"),
                "zodb_s3blobs.s3client": fake_s3client,
                "zodb_s3blobs.cache": fake_cache,
            },
        ):
            ZODB.config.storageFromString(config_text).close()
        return mock_s3_client_cls

    def test_zconfig_s3_timeouts_passed_when_set(self):
        """S3 timeout keys reach S3Client under its argument names."""
        mock_s3_client_cls = self._open_with_fake_s3(
            """s3-connect-timeout 20
            s3-read-timeout 120
            s3-download-connect-timeout 3
            s3-download-read-timeout 7.5
            s3-download-max-attempts 3"""
        )
        kwargs = mock_s3_client_cls.call_args.kwargs
        assert kwargs["connect_timeout"] == 20
        assert kwargs["read_timeout"] == 120
        assert kwargs["download_connect_timeout"] == 3
        assert kwargs["download_read_timeout"] == 7.5
        assert kwargs["download_max_attempts"] == 3

    def test_zconfig_s3_timeouts_omitted_when_unset(self):
        """Unset timeout keys are not passed, so zodb-s3blobs' defaults apply."""
        mock_s3_client_cls = self._open_with_fake_s3()
        kwargs = mock_s3_client_cls.call_args.kwargs
        assert not set(kwargs) & {
            "connect_timeout",
            "read_timeout",
            "download_connect_timeout",
            "download_read_timeout",
            "download_max_attempts",
        }


class TestCacheConfigMigration:
    """#63: new cache knobs + cache-local-mb deprecation alias."""

    pytestmark = pytest.mark.db

    def test_cache_shared_mb_zconfig(self):
        """cache-shared-mb threads through to storage._shared_cache size."""
        from tests.conftest import DSN
        from ZODB.config import storageFromString

        zconf = f"""\
%import zodb_pgjsonb
<pgjsonb>
  dsn {DSN}
  cache-shared-mb 64
  cache-per-connection-mb 4
</pgjsonb>
        """
        storage = storageFromString(zconf)
        try:
            assert storage._shared_cache._max_bytes == 64 * 1_000_000
            assert storage._load_cache._max_size == 4 * 1_000_000
        finally:
            storage.close()

    def test_cache_local_mb_deprecation_alias(self):
        """cache-local-mb still works, warns, maps to cache_shared_mb."""
        from tests.conftest import DSN
        from ZODB.config import storageFromString

        import warnings

        zconf = f"""\
%import zodb_pgjsonb
<pgjsonb>
  dsn {DSN}
  cache-local-mb 128
</pgjsonb>
        """
        with warnings.catch_warnings(record=True) as wlist:
            warnings.simplefilter("always")
            storage = storageFromString(zconf)
            try:
                assert storage._shared_cache._max_bytes == 128 * 1_000_000
                dep = [
                    w
                    for w in wlist
                    if issubclass(w.category, DeprecationWarning)
                    and "cache_local_mb" in str(w.message)
                ]
                assert dep, "expected DeprecationWarning for cache_local_mb"
            finally:
                storage.close()


class TestCacheWarmHerdConfig:
    """#59: cache-warm-{delay,jitter,concurrency,wait-max,batch-size,batch-pause}."""

    pytestmark = pytest.mark.db

    def test_warm_knob_defaults(self):
        """Omitting all six knobs uses the documented production defaults."""
        from tests.conftest import DSN
        from ZODB.config import storageFromString

        clean_db()
        zconf = f"""\
%import zodb_pgjsonb
<pgjsonb>
  dsn {DSN}
</pgjsonb>
        """
        storage = storageFromString(zconf)
        try:
            w = storage._warmer
            assert w is not None
            assert w._delay == 15
            assert w._jitter == 30
            assert w._concurrency == 2
            assert w._wait_max == 300
            assert w._batch_size == 500
            assert w._batch_pause == 0.5
            # The DSN of the DDL path: the plain one plus a
            # connect_timeout, for the lock connection (#155).
            assert w._dsn == storage._ddl_dsn
        finally:
            storage.close()

    def test_warm_knobs_override(self):
        """All six new knobs thread through ZConfig → PGJsonbStorage → CacheWarmer."""
        from tests.conftest import DSN
        from ZODB.config import storageFromString

        clean_db()
        zconf = f"""\
%import zodb_pgjsonb
<pgjsonb>
  dsn {DSN}
  cache-warm-pct 5
  cache-warm-delay 7
  cache-warm-jitter 11
  cache-warm-concurrency 3
  cache-warm-wait-max 60
  cache-warm-batch-size 250
  cache-warm-batch-pause 0.25
</pgjsonb>
        """
        storage = storageFromString(zconf)
        try:
            w = storage._warmer
            assert w is not None
            assert w._delay == 7
            assert w._jitter == 11
            assert w._concurrency == 3
            assert w._wait_max == 60
            assert w._batch_size == 250
            assert w._batch_pause == 0.25
            # The DSN of the DDL path: the plain one plus a
            # connect_timeout, for the lock connection (#155).
            assert w._dsn == storage._ddl_dsn
        finally:
            storage.close()
