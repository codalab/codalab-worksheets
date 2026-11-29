import os
import unittest

from io import BytesIO
from threading import Thread

from codalab.lib.beam.MultiReaderFileStream import MultiReaderFileStream

LOOKBACK = 1000
CHUNK = 500
DATA = os.urandom(10 * LOOKBACK)


def make_stream():
    return MultiReaderFileStream(BytesIO(DATA), lookback_length=LOOKBACK)


class MultiReaderFileStreamTest(unittest.TestCase):
    def test_readers_see_same_data(self):
        """Both readers should read the full contents of the underlying file object."""
        stream = make_stream()
        reader_1, reader_2 = stream.readers
        out_1, out_2 = b'', b''
        while True:
            chunk_1 = reader_1.read(CHUNK)
            chunk_2 = reader_2.read(CHUNK)
            if not chunk_1 and not chunk_2:
                break
            out_1 += chunk_1
            out_2 += chunk_2
        self.assertEqual(DATA, out_1)
        self.assertEqual(DATA, out_2)

    def test_buffer_trimmed_to_lookback(self):
        """The buffer starts at the slowest reader's position minus the lookback length."""
        stream = make_stream()
        reader_1, reader_2 = stream.readers
        for _ in range(10):
            reader_1.read(CHUNK)
            reader_2.read(CHUNK)
        self.assertEqual([5000, 5000], stream._pos)
        self.assertEqual(5000 - LOOKBACK, stream._buffer_start_pos)

    def test_fast_reader_is_throttled(self):
        """The fastest reader can't get more than MAX_THRESHOLD ahead of the slowest reader."""
        stream = make_stream()
        reader_1, reader_2 = stream.readers
        fast = Thread(target=lambda: [reader_1.read(CHUNK) for _ in range(len(DATA) // CHUNK)])
        fast.daemon = True
        fast.start()
        fast.join(timeout=1)
        # Reader 2 hasn't moved, so reader 1 must be stuck at the threshold.
        self.assertTrue(fast.is_alive())
        self.assertLessEqual(stream._pos[0], stream.MAX_THRESHOLD)
        # Once reader 2 catches up, reader 1 can finish.
        while reader_2.read(CHUNK):
            pass
        fast.join(timeout=10)
        self.assertFalse(fast.is_alive())
        self.assertEqual(len(DATA), stream._pos[0])

    def test_backwards_seek_within_lookback(self):
        """A backwards seek within the lookback length succeeds and rereads the same data."""
        stream = make_stream()
        reader_1, reader_2 = stream.readers
        for _ in range(10):
            reader_1.read(CHUNK)
            reader_2.read(CHUNK)
        start = stream._buffer_start_pos
        reader_1.seek(start)
        self.assertEqual(DATA[start : start + CHUNK], reader_1.read(CHUNK))

    def test_backwards_seek_past_lookback(self):
        """A backwards seek past the lookback length raises an AssertionError."""
        stream = make_stream()
        reader_1, reader_2 = stream.readers
        for _ in range(10):
            reader_1.read(CHUNK)
            reader_2.read(CHUNK)
        with self.assertRaises(AssertionError):
            reader_1.seek(0)
