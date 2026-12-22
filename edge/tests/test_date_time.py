"""Réserve A1 de J2.5.1-A : format date-time (D152). Aucun horodatage n'est modifié."""
from __future__ import annotations

import json
import unittest
from datetime import datetime, timezone

from jsonschema import FormatChecker

from edge.config import SCHEMA_PATH
from edge.models import EdgeRejection, Reason, Stage
from edge.tests import fixtures
from edge.validator import JSONSCHEMA_FORMATS, ContractValidator, collect_date_time_fields, parse_contract_time

VALIDATOR = ContractValidator()


class DateTimeTest(unittest.TestCase):
    def reason_for(self, field: str, value):
        m = fixtures.synthetic()
        m[field] = value
        try:
            VALIDATOR.validate(m)
        except EdgeRejection as exc:
            return exc.rejection
        return None

    def test_valid_dates_accepted(self):
        for value in ("2026-12-21T10:00:00.000Z", "2028-02-29T23:59:59.999Z", "0001-01-01T00:00:00.000Z",
                      "9999-12-31T23:59:59.999Z", "2026-12-31T00:00:00.000Z"):
            for field in ("event_time", "sent_time"):
                with self.subTest(value=value, field=field):
                    self.assertIsNone(self.reason_for(field, value))

    def test_impossible_calendar_values_rejected(self):
        cases = {"mois 13": "2026-13-01T00:00:00.000Z", "mois 00": "2026-00-10T00:00:00.000Z",
                 "jour 32": "2026-12-32T00:00:00.000Z", "jour 00": "2026-01-00T00:00:00.000Z",
                 "30 février": "2026-02-30T10:00:00.000Z", "29 février non bissextile": "2026-02-29T10:00:00.000Z",
                 "heure 24": "2026-12-21T24:00:00.000Z", "heure 25": "2026-12-21T25:00:00.000Z",
                 "minute 60": "2026-12-21T23:60:00.000Z", "seconde 60": "2026-12-21T23:59:60.000Z",
                 "année 0000": "0000-01-01T00:00:00.000Z", "tout faux": "2026-13-40T25:61:61.000Z"}
        for label, value in cases.items():
            for field in ("event_time", "sent_time"):
                with self.subTest(label=label, field=field):
                    rejection = self.reason_for(field, value)
                    self.assertIsNotNone(rejection)
                    self.assertEqual(rejection.reason, Reason.INVALID_DATE_TIME)
                    self.assertEqual(rejection.stage, Stage.CONTRACT)
                    self.assertEqual(rejection.path, field)
                    self.assertIn(repr(value), rejection.detail)

    def test_lexical_form_still_enforced_by_pattern(self):
        cases = {"fuseau +00:00": ("2026-12-21T10:00:00.000+00:00", Reason.SCHEMA_VALIDATION_FAILED),
                 "sans fuseau": ("2026-12-21T10:00:00.000", Reason.SCHEMA_VALIDATION_FAILED),
                 "sans fraction": ("2026-12-21T10:00:00Z", Reason.SCHEMA_VALIDATION_FAILED),
                 "fraction 6 chiffres": ("2026-12-21T10:00:00.123456Z", Reason.SCHEMA_VALIDATION_FAILED),
                 "z minuscule": ("2026-12-21T10:00:00.000z", Reason.SCHEMA_VALIDATION_FAILED),
                 "espace au lieu de T": ("2026-12-21 10:00:00.000Z", Reason.SCHEMA_VALIDATION_FAILED),
                 "saut de ligne final": ("2026-12-21T10:00:00.000Z\n", Reason.STRICT_PATTERN_VALIDATION_FAILED),
                 "nombre": (1766311200000, Reason.SCHEMA_VALIDATION_FAILED),
                 "null": (None, Reason.SCHEMA_VALIDATION_FAILED)}
        for label, (value, reason) in cases.items():
            with self.subTest(label=label):
                self.assertEqual(self.reason_for("event_time", value).reason, reason)

    def test_date_time_fields_deduced_from_schema(self):
        schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
        self.assertEqual(set(collect_date_time_fields(schema)), {("event_time",), ("sent_time",)})
        self.assertEqual(set(VALIDATOR.date_time_fields), {("event_time",), ("sent_time",)})

    def test_format_checker_is_explicit_and_environment_independent(self):
        self.assertEqual(JSONSCHEMA_FORMATS, ("uuid",))
        self.assertEqual(set(VALIDATOR._validator.format_checker.checkers), {"uuid"})
        # Tout format du schéma est traité : uuid par jsonschema, date-time par l'Edge (D152).
        schema_text = SCHEMA_PATH.read_text(encoding="utf-8")
        formats = {f for f in ("uuid", "date-time", "email", "uri", "date", "time", "ipv4", "hostname")
                   if f'"format": "{f}"' in schema_text}
        self.assertEqual(formats, {"uuid", "date-time"})
        self.assertFalse("date-time" in FormatChecker(formats=JSONSCHEMA_FORMATS).checkers)

    def test_parse_contract_time_is_utc_and_does_not_alter_value(self):
        value = "2026-12-17T10:01:03.002Z"
        self.assertEqual(parse_contract_time(value), datetime(2026, 12, 17, 10, 1, 3, 2000, tzinfo=timezone.utc))
        m = fixtures.replay()
        before = dict(m)
        VALIDATOR.validate(m)
        self.assertEqual(m, before)
        with self.assertRaises(ValueError):
            parse_contract_time("2026-12-17T10:01:03.002")


if __name__ == "__main__":
    unittest.main()
