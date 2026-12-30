"""Décodage de la charge utile (étape E1) : erreurs de décodage distinctes des erreurs de contrat."""
from __future__ import annotations

import unittest

from edge.decoder import decode_payload
from edge.models import EdgeRejection, Reason, Stage
from edge.tests import fixtures


class DecoderTest(unittest.TestCase):
    def assert_rejected(self, payload, reason: Reason):
        with self.assertRaises(EdgeRejection) as ctx:
            decode_payload(payload)
        self.assertEqual((ctx.exception.rejection.reason, ctx.exception.rejection.stage), (reason, Stage.DECODING))
        self.assertTrue(ctx.exception.rejection.detail)
        return ctx.exception.rejection

    def test_valid_json_bytes_and_str(self):
        message = fixtures.synthetic()
        raw = fixtures.payload(message)
        self.assertEqual(decode_payload(raw), message)
        self.assertEqual(decode_payload(bytearray(raw)), message)
        self.assertEqual(decode_payload(memoryview(raw)), message)
        self.assertEqual(decode_payload(raw.decode("utf-8")), message)

    def test_decoded_object_is_not_normalised(self):
        message = fixtures.synthetic()
        message["device_id"] = "MON-501\n"                 # conservé tel quel : la validation le jugera
        self.assertEqual(decode_payload(fixtures.payload(message))["device_id"], "MON-501\n")

    def test_invalid_json(self):
        for raw in (b"{", b'{"a": 1,}', b"{'a': 1}", b"not json", b'{"a": 1} trailing', b"\xef\xbb\xbf{}"):
            with self.subTest(raw=raw):
                self.assert_rejected(raw, Reason.INVALID_JSON)

    def test_non_json_constants_are_rejected(self):
        for raw in (b'{"x": NaN}', b'{"x": Infinity}', b'{"x": -Infinity}'):
            with self.subTest(raw=raw):
                rejection = self.assert_rejected(raw, Reason.INVALID_JSON)
                self.assertIn("non JSON", rejection.detail)

    def test_empty_payload(self):
        for raw in (b"", "", b"   ", b"\n"):
            with self.subTest(raw=raw):
                rejection = self.assert_rejected(raw, Reason.INVALID_JSON)
                self.assertEqual(rejection.detail, "charge utile vide")

    def test_undecodable_bytes(self):
        for raw in (b"\xff\xfe{}", b'{"device_id": "MON-\xe9"}', b"\x80"):
            with self.subTest(raw=raw):
                self.assert_rejected(raw, Reason.INVALID_ENCODING)

    def test_unexpected_json_structure(self):
        for raw in (b"[]", b"[1, 2]", b'"text"', b"42", b"null", b"true"):
            with self.subTest(raw=raw):
                self.assert_rejected(raw, Reason.NOT_A_JSON_OBJECT)

    def test_excessive_nesting_is_rejected_as_invalid_json(self):
        for raw in (b"[" * 100_000, b'{"a":' * 20_000 + b"1" + b"}" * 20_000):
            with self.subTest(size=len(raw)):
                self.assert_rejected(raw, Reason.INVALID_JSON)

    def test_unsupported_payload_type(self):
        with self.assertRaises(TypeError):
            decode_payload(42)


if __name__ == "__main__":
    unittest.main()
