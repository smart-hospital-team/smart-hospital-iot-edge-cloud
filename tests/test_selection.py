"""Sélection des patients Replay (J2.4.2, D108 à D113) : fonction pure, configuration et ordonnanceur.

Identifiants des tests : reports/J2.4.2_CADRAGE.md, § 7, et docs/J2.4_PLAN_DE_TEST.md, § 3.3 (T-SEL-…).
Les tests de bout en bout par la ligne de commande sont dans test_cli_selection.py.
"""
from __future__ import annotations

import copy
import hashlib
import json
import unittest
from collections import defaultdict
from dataclasses import replace
from pathlib import Path

import support
import test_regression_reference as nr
from simulator.config import ConfigError, SimulatorConfig
from simulator.contract import truncate_to_ms
from simulator.reference import DeviceAssignment, load_assignments, resolve
from simulator.replay import ReplayRunner
from simulator.selection import (STRATEGY_ALL, STRATEGY_COUNT, STRATEGY_IDS, SelectionError, parse_patient_ids,
                                 select_replay_patients)

RUN_ID = support.EXAMPLE_RUN_ID
REF_V1 = json.loads(nr.REFERENCE_FILE.read_text(encoding="utf-8"))["fingerprints"]
REF_V2 = json.loads(nr.REFERENCE_V2_FILE.read_text(encoding="utf-8"))["fingerprints"]


class ParsePatientIdsTest(unittest.TestCase):
    """D109, D110 : syntaxe de la liste (T-SEL-09, volet unitaire ; T-SEL-04, volet syntaxique)."""

    def test_accepted_forms_give_the_same_list(self):
        forms = [["Patient_23,Patient_5"],            # PowerShell sans guillemets, ou avec guillemets
                 ["Patient_23", "Patient_5"],          # séparés par des espaces ; PowerShell « Patient_23, Patient_5 »
                 ["Patient_23,", "Patient_5"],         # bash : « Patient_23, Patient_5 » sans guillemets
                 ["Patient_23, Patient_5"],            # un seul argument entre guillemets, avec espace
                 ["Patient_23 Patient_5"],
                 ["Patient_23", ",Patient_5"],
                 "Patient_23,Patient_5"]               # chaîne seule : un argument
        for values in forms:
            with self.subTest(values=values):
                self.assertEqual(parse_patient_ids(values), ("Patient_23", "Patient_5"))

    def test_typed_order_is_kept(self):
        self.assertEqual(parse_patient_ids(["Patient_23,Patient_5,Patient_13"]),
                         ("Patient_23", "Patient_5", "Patient_13"))

    def test_invalid_lists_are_refused_without_correction(self):
        for values in ([], [""], ["   "],                                   # liste vide
                       ["Patient_5,,Patient_13"], [",Patient_5"], ["Patient_5,"],
                       ["Patient_23,", ",Patient_5"],                      # segment vide
                       ["Patient_01"], ["patient_5"], ["MON-005"], ["Patient_0"], ["Patient_ 5"],  # malformés
                       ["Patient_5,Patient_5"], ["Patient_5", "Patient_5"]):                      # doublons
            with self.subTest(values=values), self.assertRaises(SelectionError):
                parse_patient_ids(values)


class SelectReplayPatientsTest(unittest.TestCase):
    """D108, D110, D111 : fonction pure, sans données réelles (ordre numérique et non lexical)."""

    def setUp(self):
        self.recordings = {"Patient_10": ("s10",), "Patient_2": ("s2a", "s2b"), "Patient_1": ("s1",)}
        self.assignments = {pid: DeviceAssignment(f"ASG-{n:03d}", pid, f"MON-{n:03d}", f"ROOM-{n}")
                            for pid, n in (("Patient_10", 10), ("Patient_2", 2), ("Patient_1", 1))}

    def test_all_patients_in_numeric_order(self):
        recs, asg, sel = select_replay_patients(self.recordings, self.assignments)
        self.assertEqual((sel.strategy, sel.requested, sel.count), (STRATEGY_ALL, None, 3))
        self.assertEqual(sel.patient_ids, ("Patient_1", "Patient_2", "Patient_10"))
        self.assertEqual(sel.device_ids, ("MON-001", "MON-002", "MON-010"))
        self.assertEqual(list(recs), ["Patient_1", "Patient_2", "Patient_10"])
        self.assertIs(recs["Patient_2"], self.recordings["Patient_2"])      # aucun échantillon copié ni modifié
        self.assertIs(asg["Patient_10"], self.assignments["Patient_10"])

    def test_first_n_patients_follow_numeric_not_lexical_order(self):
        _, _, sel = select_replay_patients(self.recordings, self.assignments, count=2)
        self.assertEqual((sel.strategy, sel.requested, sel.patient_ids), (STRATEGY_COUNT, 2, ("Patient_1", "Patient_2")))

    def test_explicit_list_is_emitted_in_numeric_order_and_request_is_kept(self):
        recs, _, sel = select_replay_patients(self.recordings, self.assignments, patient_ids=["Patient_10,Patient_1"])
        self.assertEqual((sel.strategy, sel.patient_ids), (STRATEGY_IDS, ("Patient_1", "Patient_10")))
        self.assertEqual(list(recs), ["Patient_1", "Patient_10"])
        self.assertEqual(sel.to_dict(), {"strategy": "ids", "requested": ["Patient_10", "Patient_1"],
                                         "patient_ids": ["Patient_1", "Patient_10"], "device_ids": ["MON-001", "MON-010"],
                                         "count": 2})

    def test_errors_are_refused_without_capping_or_deduplication(self):
        for kwargs in ({"count": 0}, {"count": -1}, {"count": 4}, {"count": True}, {"count": 2.0},
                       {"patient_ids": ["Patient_3"]}, {"patient_ids": ["Patient_1", "Patient_1"]},
                       {"patient_ids": ["Patient_01"]}, {"patient_ids": []},
                       {"count": 1, "patient_ids": ["Patient_1"]}):
            with self.subTest(**{k: repr(v) for k, v in kwargs.items()}), self.assertRaises(SelectionError):
                select_replay_patients(self.recordings, self.assignments, **kwargs)
        with self.assertRaisesRegex(SelectionError, "Patient_3"):
            select_replay_patients(self.recordings, self.assignments, patient_ids=["Patient_1,Patient_3"])

    def test_inputs_are_never_modified(self):
        recs_before, asg_before = copy.deepcopy(self.recordings), copy.deepcopy(self.assignments)
        order_before = list(self.recordings)
        for kwargs in ({}, {"count": 1}, {"patient_ids": ["Patient_2"]}):
            select_replay_patients(self.recordings, self.assignments, **kwargs)
        self.assertEqual((self.recordings, self.assignments), (recs_before, asg_before))
        self.assertEqual(list(self.recordings), order_before)


class SelectionConfigTest(unittest.TestCase):
    """D110 : contrôles syntaxiques dans SimulatorConfig, avant toute lecture de fichier."""

    def test_syntax_is_checked_without_reading_any_file(self):
        absent = Path("chemin/absent/Numerics.csv")                     # jamais lu par la configuration
        for kwargs in ({"replay_patients": 0}, {"replay_patients": -1}, {"replay_patients": True},
                       {"replay_patients": "5"}, {"replay_patient_ids": ("Patient_01",)},
                       {"replay_patient_ids": ("Patient_5,,Patient_13",)}, {"replay_patient_ids": ()},
                       {"replay_patients": 2, "replay_patient_ids": ("Patient_1",)}):
            with self.subTest(**{k: repr(v) for k, v in kwargs.items()}), self.assertRaises(ConfigError):
                SimulatorConfig(source_path=absent, **kwargs)

    def test_list_is_normalized(self):
        config = SimulatorConfig(replay_patient_ids=("Patient_23,", "Patient_5"))
        self.assertEqual(config.replay_patient_ids, ("Patient_23", "Patient_5"))
        self.assertIsNone(SimulatorConfig().replay_patient_ids)


@unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
class SelectionReplayTest(unittest.TestCase):
    """Sélection appliquée comme dans cli.run (filtrage, puis ReplayRunner), avec la source réelle."""

    _full: dict = {}

    @classmethod
    def setUpClass(cls):
        cls.rec = support.recordings()
        cls.assign = resolve(cls.rec, load_assignments(support.REFERENCE_DIR))

    def run_replay(self, selection: dict | None = None, *, loops: int = 1, recordings=None):
        recordings = recordings or self.rec
        kwargs = {}
        if selection is not None:
            recordings, assignments, sel = select_replay_patients(recordings, self.assign, **selection)
            kwargs["replay_selection"] = sel.to_dict()
        else:
            assignments = self.assign
        pub, snapshots = support.RecordingPublisher(), []
        runner = ReplayRunner(recordings, assignments, pub, support.audited_integrity(), speed=1.0, test_mode=False,
                              clock=support.FakeClock(), on_manifest=lambda m: snapshots.append(m.to_dict()),
                              run_id_factory=lambda: RUN_ID, loops=loops, **kwargs)
        manifest = runner.run().to_dict()
        return manifest, [(t, p) for t, p, *_ in pub.messages], snapshots

    def full_run(self, loops: int):
        if loops not in self._full:
            self._full[loops] = self.run_replay(loops=loops)
        return self._full[loops]

    @staticmethod
    def by_device(messages) -> dict:
        out = defaultdict(list)
        for topic, payload in messages:
            out[json.loads(payload)["device_id"]].append((topic, payload))
        return out

    # -- T-SEL-01 -------------------------------------------------------------------------------
    def test_default_selects_all_patients_and_output_is_unchanged(self):
        m, msgs, snapshots = self.full_run(1)
        self.assertEqual(nr.strict_fingerprint(msgs), REF_V2["strict_speed_1"])                   # NR-09
        self.assertEqual(nr.strict_fingerprint(nr.as_v1(msgs)), REF_V1["strict_speed_1"])         # NR-02
        self.assertEqual(nr.normalized_fingerprint(msgs, truncate_to_ms(support.FakeClock().start), "v2"),
                         REF_V2["normalized_speed_1"])
        sel = m["replay_selection"]
        self.assertEqual((sel["strategy"], sel["requested"], sel["count"]), ("all", None, 53))
        self.assertEqual(sel["patient_ids"], [f"Patient_{n}" for n in range(1, 54)])
        self.assertEqual(sel["device_ids"], [f"MON-{n:03d}" for n in range(1, 54)])
        self.assertEqual(len(snapshots), 2)                                                        # NR-04

    # -- T-SEL-02 -------------------------------------------------------------------------------
    def test_first_n_patients_are_byte_identical_to_the_full_run(self):
        m, msgs, _ = self.run_replay({"count": 5})
        self.assertEqual(len(msgs), 2_405)
        got, full = self.by_device(msgs), self.by_device(self.full_run(1)[1])
        self.assertEqual(sorted(got), [f"MON-{n:03d}" for n in range(1, 6)])
        for device, messages in got.items():
            self.assertEqual(messages, full[device], device)                      # mêmes topics, mêmes octets
        self.assertEqual(m["replay_selection"]["patient_ids"], [f"Patient_{n}" for n in range(1, 6)])

    # -- T-SEL-03 -------------------------------------------------------------------------------
    def test_explicit_list_numeric_order_identities_and_source_kept(self):
        m, msgs, _ = self.run_replay({"patient_ids": ["Patient_23,Patient_5,Patient_13"]})
        self.assertEqual(len(msgs), 3 * 481)
        per_tick = defaultdict(list)
        for _, payload in msgs:
            x = json.loads(payload)
            per_tick[x["simulation"]["tick"]].append(x["patient_id"])
            n, i = int(x["patient_id"].split("_")[1]), x["source"]["sample_index"]
            self.assertEqual(x["device_id"], self.assign[x["patient_id"]].device_id)       # aucune renumérotation
            self.assertEqual(x["source"]["line"], 2 + (n - 1) * 481 + i)
        self.assertTrue(all(order == ["Patient_5", "Patient_13", "Patient_23"] for order in per_tick.values()))
        self.assertEqual(m["replay_selection"], {"strategy": "ids", "requested": ["Patient_23", "Patient_5", "Patient_13"],
                                                 "patient_ids": ["Patient_5", "Patient_13", "Patient_23"],
                                                 "device_ids": ["MON-005", "MON-013", "MON-023"], "count": 3})
        full = self.by_device(self.full_run(1)[1])
        for device, messages in self.by_device(msgs).items():
            self.assertEqual(messages, full[device], device)

    # -- T-SEL-06 -------------------------------------------------------------------------------
    def test_manifest_block_and_statistics_limited_to_the_selection(self):
        m, msgs, _ = self.run_replay({"count": 5})
        devices = [f"MON-{n:03d}" for n in range(1, 6)]
        self.assertEqual(m["replay_selection"], {"strategy": "count", "requested": 5,
                                                 "patient_ids": [f"Patient_{n}" for n in range(1, 6)],
                                                 "device_ids": devices, "count": 5})
        self.assertEqual(m["expected_messages_per_device"], {d: 481 for d in devices})
        self.assertEqual(m["expected_messages_total"], 2_405)
        self.assertEqual(m["stats"]["messages_published_per_device"], {d: 481 for d in devices})
        self.assertEqual((m["stats"]["messages_published"], m["status"]), (2_405, "completed"))
        self.assertEqual(m["source"]["sha256"], support.audited_integrity().sha256)    # fichier complet
        full = self.full_run(1)[0]
        self.assertTrue(set(full) <= set(m) and "replay_selection" in m)                # strictement additif
        self.assertEqual(set(m["stats"]), set(full["stats"]))

    # -- T-SEL-07 -------------------------------------------------------------------------------
    def test_selection_with_two_passes(self):
        m, msgs, _ = self.run_replay({"count": 3}, loops=2)
        self.assertEqual(len(msgs), 2_886)
        self.assertEqual((m["plan"]["ticks_per_loop"], m["plan"]["loops_completed"]), (481, 2))
        seqs = defaultdict(list)
        for _, payload in msgs:
            x = json.loads(payload)
            seqs[x["device_id"]].append(x["sequence"])
        self.assertTrue(all(s == list(range(962)) for s in seqs.values()))
        full = self.by_device(self.full_run(2)[1])
        for device, messages in self.by_device(msgs).items():
            self.assertEqual(messages, full[device], device)

    # -- T-SEL-08 (REP-01) ------------------------------------------------------------------------
    def test_selection_is_deterministic(self):
        outputs = [self.run_replay({"patient_ids": ["Patient_23", "Patient_5"]})[1] for _ in range(2)]
        digests = [hashlib.sha256(b"".join(t.encode() + b"\n" + p + b"\n" for t, p in out)).hexdigest()
                   for out in outputs]
        self.assertEqual(digests[0], digests[1])
        self.assertEqual(len(outputs[0]), 962)

    # -- T-SEL-11 -------------------------------------------------------------------------------
    def test_selecting_all_53_equals_the_default_run_except_the_selection_block(self):
        m, msgs, _ = self.run_replay({"count": 53})
        full_m, full_msgs, _ = self.full_run(1)
        self.assertEqual(msgs, full_msgs)                                                   # octets identiques
        strip = lambda d: {k: v for k, v in d.items() if k != "replay_selection"}           # noqa: E731
        self.assertEqual(strip(m), strip(full_m))
        self.assertEqual((m["replay_selection"]["strategy"], m["replay_selection"]["requested"]), ("count", 53))
        self.assertEqual(full_m["replay_selection"]["strategy"], "all")

    # -- T-SEL-12 : longueurs inégales, option A (D112) -----------------------------------------
    def test_unequal_lengths_option_a(self):
        last = self.rec["Patient_53"][-1]
        rec2 = dict(self.rec)
        rec2["Patient_53"] = self.rec["Patient_53"] + (
            replace(last, time_s=last.time_s + 1, sample_index=481, line=last.line + 1),)   # source dérogatoire : 482
        selection = {"patient_ids": ["Patient_1", "Patient_2"]}
        for loops, differing in ((1, 0), (2, 962)):
            with self.subTest(loops=loops):
                full_m, full_msgs, _ = self.run_replay(loops=loops, recordings=rec2)
                m, msgs, _ = self.run_replay(selection, loops=loops, recordings=rec2)
                self.assertEqual((m["plan"]["ticks_per_loop"], full_m["plan"]["ticks_per_loop"]), (481, 482))
                self.assertEqual(len(msgs), 2 * 481 * loops)
                got, full = self.by_device(msgs), self.by_device(full_msgs)
                diff = sum(a != b for d in got for a, b in zip(got[d], full[d]))
                self.assertEqual(diff, differing)            # limite acceptée : seul le passage 2 est décalé
                ticks = sorted({json.loads(p)["simulation"]["tick"] for _, p in msgs})
                self.assertEqual(ticks, list(range(481 * loops)))                         # le run reste cohérent
                for _, payload in msgs:
                    x = json.loads(payload)
                    self.assertEqual(x["source"]["sample_index"], x["simulation"]["tick"] % 481)

    def test_runner_refuses_a_selection_inconsistent_with_its_streams(self):
        _, _, sel = select_replay_patients(self.rec, self.assign, count=2)
        with self.assertRaises(ValueError):
            ReplayRunner(self.rec, self.assign, support.RecordingPublisher(), support.audited_integrity(),
                         speed=1.0, test_mode=False, replay_selection=sel.to_dict())


if __name__ == "__main__":
    unittest.main()
