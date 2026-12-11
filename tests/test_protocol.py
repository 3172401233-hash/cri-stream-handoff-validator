import json
import unittest

from cri_stream_handoff_validator.protocol import (
    FRAME_HEADER,
    FRAME_MAGIC,
    FrameDecoder,
    WindowSize,
    encode_frame,
)
from cri_stream_handoff_validator.limits import BufferLimitError


class ProtocolTests(unittest.TestCase):
    def test_frame_roundtrip_across_arbitrary_chunks(self):
        message = {"type": "resize", "rows": 24, "cols": 80, "ok": True}
        frame = encode_frame(message)
        decoder = FrameDecoder()
        decoded = []
        for index in range(0, len(frame), 7):
            decoded.extend(decoder.feed(frame[index:index + 7]))
        self.assertEqual(decoded, [message])
        self.assertEqual(decoder.frames_decoded, 1)
        self.assertEqual(decoder.buffered_bytes(), 0)

    def test_oversized_and_invalid_magic_rejected(self):
        oversized = FRAME_HEADER.pack(FRAME_MAGIC, 100) + b"x" * 16
        with self.assertRaises(BufferLimitError):
            list(FrameDecoder(max_frame_bytes=16).feed(oversized))
        invalid = FRAME_HEADER.pack(b"NOPE", 0)
        with self.assertRaises(BufferLimitError):
            list(FrameDecoder().feed(invalid))

    def test_window_validation(self):
        WindowSize(24, 80).validate()
        with self.assertRaises(ValueError):
            WindowSize(0, 80).validate()

    def test_frame_is_json(self):
        frame = encode_frame({"a": 1})
        length = FRAME_HEADER.size + 2
        payload = frame[FRAME_HEADER.size:]
        self.assertEqual(json.loads(payload), {"a": 1})
        self.assertGreater(len(frame), length - 2)


if __name__ == "__main__":
    unittest.main()
