"""Réserve A2 de J2.5.1-A : clés JSON dupliquées (D152). Distinct de deux messages de même message_id."""
from __future__ import annotations

import unittest

from edge.checker import MessageChecker
from edge.decoder import decode_payload
from edge.models import EdgeRejection, Reason, Stage
from edge.tests import fixtures

CHECKER = MessageChecker()


def with_duplicate(container: str | None, key: str, value: str) -> bytes:
    """Charge utile de l'exemple § 9.5 où la clé key est répétée dans l'objet container (None : racine)."""
    raw = fixtures.payload(fixtures.synthetic()).decode("utf-8")
    if container is None:
        return ("{" + f'"{key}":{value},' + raw[1:]).encode("utf-8")
    marker = f'"{container}":{{'
    assert raw.count(marker) == 1, marker
    return raw.replace(marker, marker + f'"{key}":{value},').encode("utf-8")


class DuplicateKeyTest(unittest.TestCase):
    def assert_duplicate(self, payload: bytes, key: str):
        with self.assertRaises(EdgeRejection) as ctx:
            decode_payload(payload)
        rejection = ctx.exception.rejection
        self.assertEqual(rejection.reason, Reason.DUPLICATE_JSON_KEY)
        self.assertEqual(rejection.stage, Stage.DECODING)
        self.assertIn(repr(key), rejection.detail)
        decision = CHECKER.check(fixtures.topic_for("MON-501"), payload)
        self.assertFalse(decision.accepted)
        self.assertEqual(decision.reason, Reason.DUPLICATE_JSON_KEY)

    def test_root_duplicate_with_different_value(self):
        self.assert_duplicate(with_duplicate(None, "sequence", "7"), "sequence")

    def test_root_duplicate_with_equal_value_is_also_rejected(self):
        self.assert_duplicate(with_duplicate(None, "schema_version", '"2.0.0"'), "schema_version")

    def test_duplicate_detected_before_version_check(self):
        # La première occurrence vaut 1.0.0 et la dernière 2.0.0 : json.loads seul aurait gardé 2.0.0.
        self.assert_duplicate(with_duplicate(None, "schema_version", '"1.0.0"'), "schema_version")

    def test_nested_duplicates_in_each_object(self):
        for container, key, value in (("vitals", "hr_bpm", "200"), ("source", "kind", '"replay"'),
                                      ("simulation", "speed", "1.0")):
            with self.subTest(container=container):
                self.assert_duplicate(with_duplicate(container, key, value), key)

    def test_deeper_nesting_and_arrays(self):
        self.assert_duplicate(b'{"a":[{"b":{"c":1,"c":1}}]}', "c")

    def test_keys_differing_by_case_are_distinct(self):
        self.assertEqual(decode_payload(b'{"HR":1,"hr":2}'), {"HR": 1, "hr": 2})

    def test_unique_keys_unchanged(self):
        m = fixtures.synthetic()
        self.assertEqual(decode_payload(fixtures.payload(m)), m)
        self.assertTrue(CHECKER.check(fixtures.topic_for(m), fixtures.payload(m)).accepted)

    def test_invalid_json_keeps_its_reason(self):
        for raw in (b'{"a":1,', b'{"a":NaN}', b"[]"):
            with self.subTest(raw=raw):
                with self.assertRaises(EdgeRejection) as ctx:
                    decode_payload(raw)
                self.assertNotEqual(ctx.exception.rejection.reason, Reason.DUPLICATE_JSON_KEY)


if __name__ == "__main__":
    unittest.main()
