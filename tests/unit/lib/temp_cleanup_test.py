import tests.unit.azure_blob_mock  # noqa: F401

import os
import tempfile
import time
import unittest
from unittest import mock

from codalab.server import rest_server
from codalab.worker import file_util


class RemoveStaleTempFilesTest(unittest.TestCase):
    def test_removes_only_old_tmp_files(self):
        with tempfile.TemporaryDirectory() as d:
            now = time.time()

            def make(name, age, size=10):
                path = os.path.join(d, name)
                with open(path, 'wb') as f:
                    f.write(b'x' * size)
                os.utime(path, (now - age, now - age))
                return path

            old = make('tmpabc.sqlite', 7200, size=100)
            fresh = make('tmpnew.sqlite', 10)
            other = make('wgunicorn-xyz', 7200)
            os.mkdir(os.path.join(d, 'tmpdir'))

            freed = file_util.remove_stale_temp_files(3600, directory=d, now=now)

            self.assertEqual(100, freed)
            self.assertFalse(os.path.exists(old))
            self.assertTrue(os.path.exists(fresh))
            self.assertTrue(os.path.exists(other))  # not a tmp* file
            self.assertTrue(os.path.isdir(os.path.join(d, 'tmpdir')))

    def test_missing_directory(self):
        self.assertEqual(0, file_util.remove_stale_temp_files(directory='/nonexistent/dir'))


class SweepRateLimitTest(unittest.TestCase):
    def setUp(self):
        rest_server._last_temp_sweep = 0.0

    def test_rate_limited(self):
        interval = rest_server.TEMP_SWEEP_INTERVAL_SECONDS
        with mock.patch.object(rest_server, 'remove_stale_temp_files') as sweep:
            self.assertTrue(rest_server.sweep_stale_temp_files(now=interval + 1))
            self.assertFalse(rest_server.sweep_stale_temp_files(now=interval + 2))
            self.assertTrue(rest_server.sweep_stale_temp_files(now=2 * interval + 2))
            self.assertEqual(2, sweep.call_count)


class OpenIndexedArchiveFileTest(unittest.TestCase):
    def test_no_temp_index_left_behind_when_index_is_missing(self):
        """If the archive exists but its index can't be read, no temp copy of the index is left."""
        bundle_dir = '/tmp/codalab/azfs-mock/devstoreaccount1/bundles/0xcleanup'
        os.makedirs(bundle_dir, exist_ok=True)
        with open(os.path.join(bundle_dir, 'contents.tar.gz'), 'wb') as f:
            f.write(b'not really an archive')
        before = {n for n in os.listdir(tempfile.gettempdir()) if n.endswith('.sqlite')}
        with self.assertRaises(Exception):
            file_util.OpenIndexedArchiveFile(
                'azfs://devstoreaccount1/bundles/0xcleanup/contents.tar.gz'
            )
        after = {n for n in os.listdir(tempfile.gettempdir()) if n.endswith('.sqlite')}
        self.assertEqual(before, after)
