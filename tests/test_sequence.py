import unittest

from cri_stream_handoff_validator.limits import BufferLimitError
from cri_stream_handoff_validator.sequence import (
    BoundedEventRing,
    BoundedOutputQueue,
    ByteReassembler,
    InputLedger,
    WindowEvent,
)


class SequenceTests(unittest.TestCase):
    def test_output_queue_hard_caps_and_partial_ack(self):
        queue = BoundedOutputQueue(max_bytes=10, max_chunks=3)
        queue.push(0, 0, b"abcde")
        queue.push(1, 5, b"fghij")
        self.assertEqual(queue.payload_bytes, 10)
        self.assertEqual(queue.ack_through(7), 5)
        self.assertEqual(queue.payload_bytes, 5)
        removed = queue.ack_through(10)
        self.assertEqual(removed, 5)
        self.assertEqual(queue.payload_bytes, 0)

        with self.assertRaises(BufferLimitError):
            queue.push(2, 0, b"x" * 11)
        queue.push(2, 0, b"a")
        queue.push(3, 1, b"b")
        queue.push(4, 2, b"c")
        with self.assertRaises(BufferLimitError):
            queue.push(5, 3, b"d")

    def test_reassembler_deduplicates_replays_and_bounds_gaps(self):
        reassembler = ByteReassembler(max_gap_bytes=8)
        self.assertEqual(reassembler.feed(0, b"abcd"), b"abcd")
        self.assertEqual(reassembler.feed(0, b"abcd"), b"")
        self.assertEqual(reassembler.feed(4, b"efgh"), b"efgh")
        self.assertEqual(reassembler.next_offset, 8)

        gap = ByteReassembler(max_gap_bytes=4)
        self.assertEqual(gap.feed(10, b"abcd"), b"")
        with self.assertRaises(BufferLimitError):
            gap.feed(20, b"ef")

    def test_input_ledger_orders_duplicates_and_partial_writes(self):
        ledger = InputLedger(max_bytes=16, max_frames=4)
        self.assertFalse(ledger.accept(0, b"hello"))
        self.assertTrue(ledger.accept(0, b"hello"))
        self.assertFalse(ledger.accept(1, b"world"))

        received = bytearray()

        def partial_write(data):
            if data == b"world":
                received.extend(b"wor")
                return 3
            if data == b"ld":
                return 0
            received.extend(data)
            return len(data)

        total = ledger.pump(partial_write)
        self.assertEqual(total, 8)
        self.assertEqual(ledger.written_bytes, 8)
        self.assertEqual(ledger.pending_bytes(), 2)

        def write_rest(data):
            received.extend(data)
            return len(data)

        ledger.pump(write_rest)
        self.assertEqual(ledger.pending_bytes(), 0)
        self.assertEqual(bytes(received), b"helloworld")

    def test_event_ring_evicts_old_window_events(self):
        ring = BoundedEventRing(max_events=2)
        ring.append(WindowEvent(0, 10, 20))
        ring.append(WindowEvent(1, 11, 21))
        ring.append(WindowEvent(2, 12, 22))
        self.assertEqual([event.seq for event in ring.list()], [1, 2])
        self.assertEqual(ring.evicted, 1)
        self.assertEqual(ring.latest().rows, 12)


if __name__ == "__main__":
    unittest.main()
