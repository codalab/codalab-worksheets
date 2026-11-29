import unittest

from codalab.server import rest_server


class ReleaseFreeMemoryTest(unittest.TestCase):
    def setUp(self):
        rest_server._last_malloc_trim = 0.0

    def test_rate_limited(self):
        interval = rest_server.MALLOC_TRIM_INTERVAL_SECONDS
        self.assertTrue(rest_server.release_free_memory(now=interval + 1))
        # Calls within the interval are skipped.
        self.assertFalse(rest_server.release_free_memory(now=interval + 2))
        self.assertFalse(rest_server.release_free_memory(now=2 * interval))
        # Once the interval has passed, it trims again.
        self.assertTrue(rest_server.release_free_memory(now=2 * interval + 2))

    def test_does_not_raise_without_glibc(self):
        from unittest import mock

        with mock.patch('ctypes.CDLL', side_effect=OSError):
            self.assertFalse(rest_server.release_free_memory(now=1e9))
