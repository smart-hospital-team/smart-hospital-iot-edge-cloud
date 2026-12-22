"""Mode Synthetic en ligne de commande (J2.4.3-C, D126 à D130).

Identifiants : reports/J2.4.3_C_CADRAGE.md, § 10 (T-SYN-11 à -13, -23, -24, -26, -32 à -39, C-03).
Aucun broker réel : JSONL, et faux client paho pour le MQTT. Les tests de collision travaillent sur des
COPIES temporaires des référentiels : les vrais fichiers ne sont jamais modifiés (vérifié par empreintes).
Les tests du mode Synthetic n'ont pas besoin de data/raw ; ceux qui lancent le Replay, si.
"""
from __future__ import annotations

import contextlib
import hashlib
import io
import json
import re
import shutil
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import support
from test_cli import read_run
from test_publisher import FakeClient
from simulator.cli import EXIT_INVALID, EXIT_OK, main
from simulator.contract import parse_utc_ms
from simulator.config import DEFAULT_SOURCE, MODE_REPLAY, MODE_SYNTHETIC, ConfigError, SimulatorConfig
from simulator.manifest import MODE_REPLAY as MANIFEST_MODE_REPLAY
from simulator.manifest import MODE_SYNTHETIC as MANIFEST_MODE_SYNTHETIC
from simulator.reference import ID_NAMESPACES, ReferenceDataError, ReferenceIds, find_collisions, load_reference_ids
from simulator.synthetic import SEED_MAX, SyntheticSeries, identity_for

REFERENCE_FILES = ("devices.csv", "assignments.csv", "rooms.csv")
SEED_LOG = re.compile(r"graine (\d+) \((user|generated)\)")
DEVICE_ROW = 'MON-{n},BEDSIDE_MONITOR,SIM-MONITOR-1,"hr,pulse,resp,spo2",1,ACTIVE,true\n'


def reference_hashes(directory: Path = support.REFERENCE_DIR) -> dict[str, str]:
    return {f: hashlib.sha256((directory / f).read_bytes()).hexdigest() for f in REFERENCE_FILES}


REAL_REFERENCE_HASHES = reference_hashes()


def read_messages(runs_dir: Path) -> tuple[dict, list[dict]]:
    """Manifeste et messages d'un run JSONL (chaque ligne est une enveloppe topic, qos, retain, payload)."""
    manifest, lines = read_run(runs_dir)
    return manifest, [envelope["payload"] for envelope in lines]


def without_variable_fields(message: dict) -> dict:
    """Message sans les champs propres à un run (run_id, message_id) ni sent_time (horloge réelle)."""
    return {k: v for k, v in message.items() if k not in ("run_id", "message_id", "sent_time")}


class CliSyntheticBase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.tmp = Path(self._tmp.name)
        self.runs = self.tmp / "runs"

    def cli(self, *args: str, runs: Path | None = None) -> int:
        return main(["--runs-dir", str(runs or self.runs), "--log-level", "ERROR", *args])

    def synthetic(self, *args: str, runs: Path | None = None) -> int:
        """Run Synthetic accéléré (--speed 1000, racine de test), comme les tests CLI existants : à la vitesse
        1.0, un passage de 481 ticks durerait 481 s réelles."""
        return self.cli("--mode", "synthetic", "--speed", "1000", *args, runs=runs)

    def assert_nothing_left(self, runs: Path | None = None):
        runs = runs or self.runs
        self.assertFalse(runs.exists() and any(runs.iterdir()), list(runs.iterdir()) if runs.exists() else None)

    def assert_parser_rejects(self, *args: str):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as cm:
            self.cli(*args)
        self.assertEqual(cm.exception.code, EXIT_INVALID)
        self.assert_nothing_left()

    def assert_refused(self, *args: str, runs: Path | None = None):
        self.assertEqual(self.cli(*args, runs=runs), EXIT_INVALID)
        self.assert_nothing_left(runs)

    def reference_copy(self) -> Path:
        copy = self.tmp / "reference"
        if not copy.exists():
            shutil.copytree(support.REFERENCE_DIR, copy)
        return copy

    def tearDown(self):
        self.assertEqual(reference_hashes(), REAL_REFERENCE_HASHES)          # T-SYN-39 : référentiels intacts


# ------------------------------------------------------------------ A. mode

class ModeTest(CliSyntheticBase):
    # -- C-03 ----------------------------------------------------------------------------------
    def test_synthetic_run_end_to_end(self):
        self.assertEqual(self.synthetic("--synthetic-patients", "7", "--synthetic-seed", "42"), EXIT_OK)
        manifest, lines = read_messages(self.runs)
        self.assertEqual(len(lines), 7 * 481)
        validator = support.schema_validator()
        self.assertTrue(all(not list(validator.iter_errors(m)) for m in lines))
        self.assertEqual({m["source"]["kind"] for m in lines}, {"synthetic"})
        self.assertEqual(sorted({m["device_id"] for m in lines}), [f"MON-{500 + k}" for k in range(1, 8)])
        self.assertEqual((manifest["mode"], manifest["source"], manifest["replay_selection"]),
                         ("synthetic", None, None))
        self.assertEqual((manifest["synthetic"]["seed"], manifest["synthetic"]["seed_origin"],
                          manifest["synthetic"]["patients_count"]), (42, "user", 7))
        self.assertEqual((manifest["status"], manifest["simulator_version"]), ("completed", "0.10.0"))
        self.assertEqual(list(self.runs.glob("*.lock")), [])

    def test_mode_constants_match_the_manifest(self):
        self.assertEqual((MODE_REPLAY, MODE_SYNTHETIC), (MANIFEST_MODE_REPLAY, MANIFEST_MODE_SYNTHETIC))

    # -- T-SYN-33 ------------------------------------------------------------------------------
    def test_unknown_modes_rejected_by_the_parser(self):
        # J2.4.4-B (D133) : « hybrid » est désormais un mode valide ; casse et valeurs composées restent refusées.
        for value in ("HYBRID", "REPLAY", "Synthetic", "", "replay,synthetic"):
            with self.subTest(mode=value):
                self.assert_parser_rejects("--mode", value)

    def test_config_rejects_unknown_mode(self):
        with self.assertRaises(ConfigError):
            SimulatorConfig(mode="HYBRID")
        config = SimulatorConfig(mode="hybrid", synthetic_patients=2)        # D133 : options obligatoires cohérentes
        self.assertEqual((config.mode, config.source_path), ("hybrid", DEFAULT_SOURCE))

    # -- T-SYN-38 ------------------------------------------------------------------------------
    def test_help_describes_both_modes(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out), self.assertRaises(SystemExit) as cm:
            main(["--help"])
        self.assertEqual(cm.exception.code, 0)
        text = " ".join(out.getvalue().split())
        for needle in ("--mode", "{replay,synthetic,hybrid}", "--mode hybrid", "--synthetic-patients", "--synthetic-seed",
                       "contrat JSON 2.0.0", "non cliniques", "seed_origin = generated", "1 à 499", "2^53 - 1"):
            self.assertIn(needle, text)
        self.assertNotIn("V1", text)
        self.assertNotIn("J2.4.4", text)                                     # Hybrid n'est plus présenté comme à venir

    # -- T-SYN-13 ------------------------------------------------------------------------------
    def test_synthetic_mode_reads_no_source(self):
        forbidden = mock.Mock(side_effect=AssertionError("lecture de data/raw en mode Synthetic"))
        with mock.patch("simulator.cli.verify_integrity", forbidden), mock.patch("simulator.cli.load_numerics", forbidden):
            self.assertEqual(self.synthetic("--synthetic-patients", "2", "--max-ticks", "3"), EXIT_OK)
        forbidden.assert_not_called()

    # -- T-SYN-24 ------------------------------------------------------------------------------
    def test_synthetic_over_mqtt_with_a_fake_client(self):
        client = FakeClient(early_ack=True)
        with mock.patch("simulator.publisher._default_client_factory", lambda cid: client):
            code = self.synthetic("--output-mode", "mqtt", "--synthetic-patients", "2", "--max-ticks", "3",
                                  "--speed", "1000")
        self.assertEqual(code, EXIT_OK)
        self.assertEqual(len(client.published), 6)
        self.assertEqual({topic for topic, *_ in client.published},
                         {"smart-hospital-test/v2/devices/MON-501/vitals", "smart-hospital-test/v2/devices/MON-502/vitals"})
        self.assertTrue(all(q == 1 and r is False for _t, _p, q, r, _mid in client.published))
        manifest = json.loads(next(self.runs.glob("*.json")).read_text(encoding="utf-8"))
        self.assertIsNotNone(manifest["limits"])                                     # protection D101 active
        self.assertEqual(list(self.runs.glob("*.lock")), [])

    # -- T-SYN-37 ------------------------------------------------------------------------------
    def test_loops_and_max_ticks(self):
        self.assertEqual(self.synthetic("--synthetic-patients", "2", "--loops", "2"), EXIT_OK)
        manifest, lines = read_messages(self.runs)
        self.assertEqual(len(lines), 2 * 962)
        self.assertEqual(manifest["plan"]["ticks_per_loop"], 481)
        self.assertEqual([m["sequence"] for m in lines if m["device_id"] == "MON-502"], list(range(962)))
        self.assert_refused("--mode", "synthetic", "--synthetic-patients", "2", "--loops", "infinite",   # D79
                            runs=self.tmp / "refus")


# ------------------------------------------------------------------ B. nombre de patients

class PatientCountTest(CliSyntheticBase):
    # -- T-SYN-11 ------------------------------------------------------------------------------
    def test_bounds_accepted(self):
        for k in (1, 499):
            runs = self.tmp / f"runs_{k}"
            with self.subTest(k=k):
                self.assertEqual(self.synthetic("--synthetic-patients", str(k), "--max-ticks", "1", runs=runs), EXIT_OK)
                manifest, lines = read_messages(runs)
                self.assertEqual(len(lines), k)
                self.assertEqual(lines[-1]["device_id"], f"MON-{500 + k}")

    def test_invalid_counts_refused(self):
        for value in ("0", "-1", "500", "1000"):
            with self.subTest(k=value):
                self.assert_refused("--mode", "synthetic", "--synthetic-patients", value)
        self.assert_refused("--mode", "synthetic")                                     # absent
        for value in ("abc", "1.5", ""):
            with self.subTest(k=value):
                self.assert_parser_rejects("--mode", "synthetic", "--synthetic-patients", value)


# ------------------------------------------------------------------ C. graine

class SeedTest(CliSyntheticBase):
    # -- T-SYN-12 ------------------------------------------------------------------------------
    def test_seed_bounds(self):
        for seed in (0, SEED_MAX):
            runs = self.tmp / f"runs_{seed}"
            with self.subTest(seed=seed):
                self.assertEqual(self.synthetic("--synthetic-patients", "1", "--synthetic-seed", str(seed),
                                                "--max-ticks", "2", runs=runs), EXIT_OK)
                manifest, lines = read_messages(runs)
                self.assertEqual((manifest["synthetic"]["seed"], manifest["synthetic"]["seed_origin"]), (seed, "user"))
                series = SyntheticSeries(seed, 1)
                self.assertEqual([(m["vitals"]["hr_bpm"], m["vitals"]["spo2_pct"]) for m in lines],
                                 [(v.hr, v.spo2) for v in (series.next_vitals(), series.next_vitals())])
        for value in ("-1", str(SEED_MAX + 1)):
            with self.subTest(seed=value):
                self.assert_refused("--mode", "synthetic", "--synthetic-patients", "1", "--synthetic-seed", value)
        for value in ("abc", "4.2"):
            with self.subTest(seed=value):
                self.assert_parser_rejects("--mode", "synthetic", "--synthetic-patients", "1", "--synthetic-seed", value)

    def test_generated_seed_is_logged_recorded_and_reproducible(self):
        with self.assertLogs("simulator", level="INFO") as logs:
            self.assertEqual(self.synthetic("--synthetic-patients", "3", "--max-ticks", "20"), EXIT_OK)
        logged = [SEED_LOG.search(m).groups() for m in logs.output if SEED_LOG.search(m)]
        self.assertEqual(len(logged), 1)
        manifest, first = read_messages(self.runs)
        seed = manifest["synthetic"]["seed"]
        self.assertEqual(manifest["synthetic"]["seed_origin"], "generated")
        self.assertEqual(logged[0], (str(seed), "generated"))                    # log = manifeste = graine utilisée
        self.assertTrue(0 <= seed <= SEED_MAX)
        # Reproduction avec la graine affichée.
        again = self.tmp / "again"
        with self.assertLogs("simulator", level="INFO") as logs:
            self.assertEqual(self.synthetic("--synthetic-patients", "3", "--max-ticks", "20",
                                            "--synthetic-seed", str(seed), runs=again), EXIT_OK)
        self.assertIn((str(seed), "user"), [SEED_LOG.search(m).groups() for m in logs.output if SEED_LOG.search(m)])
        manifest2, second = read_messages(again)
        self.assertEqual(manifest2["synthetic"]["seed_origin"], "user")
        self.assertEqual([(m["device_id"], m["sequence"], m["vitals"], m["simulation"]["tick"]) for m in first],
                         [(m["device_id"], m["sequence"], m["vitals"], m["simulation"]["tick"]) for m in second])
        self.assertEqual(manifest["synthetic"]["patients"], manifest2["synthetic"]["patients"])
        self.assertNotEqual(manifest["run_id"], manifest2["run_id"])

    def test_two_runs_with_the_same_seed_are_identical(self):
        runs_a, runs_b = self.tmp / "a", self.tmp / "b"
        for runs in (runs_a, runs_b):
            self.assertEqual(self.synthetic("--synthetic-patients", "4", "--synthetic-seed", "2026", "--max-ticks", "30",
                                            runs=runs), EXIT_OK)
        (ma, a), (mb, b) = read_messages(runs_a), read_messages(runs_b)
        rel = lambda m, man: parse_utc_ms(m["event_time"]) - parse_utc_ms(man["replay_start"])   # noqa: E731
        self.assertEqual([without_variable_fields(m) | {"event_time": rel(m, ma)} for m in a],
                         [without_variable_fields(m) | {"event_time": rel(m, mb)} for m in b])

    def test_different_seeds_differ(self):
        runs_a, runs_b = self.tmp / "a", self.tmp / "b"
        self.assertEqual(self.synthetic("--synthetic-patients", "2", "--synthetic-seed", "1", "--max-ticks", "30",
                                        runs=runs_a), EXIT_OK)
        self.assertEqual(self.synthetic("--synthetic-patients", "2", "--synthetic-seed", "2", "--max-ticks", "30",
                                        runs=runs_b), EXIT_OK)
        self.assertNotEqual([m["vitals"] for m in read_messages(runs_a)[1]], [m["vitals"] for m in read_messages(runs_b)[1]])


# ------------------------------------------------------------------ D. incompatibilités

class CompatibilityTest(CliSyntheticBase):
    # -- T-SYN-23 ------------------------------------------------------------------------------
    def test_synthetic_options_refused_in_replay(self):
        for args in (("--synthetic-patients", "3"), ("--synthetic-seed", "1"),
                     ("--mode", "replay", "--synthetic-patients", "3"), ("--mode", "replay", "--synthetic-seed", "0")):
            with self.subTest(args=args):
                self.assert_refused(*args)

    def test_replay_options_refused_in_synthetic(self):
        base = ("--mode", "synthetic", "--synthetic-patients", "2")
        for extra in (("--replay-patients", "2"), ("--replay-patient-ids", "Patient_1"),
                      ("--source", str(DEFAULT_SOURCE)), ("--source", str(self.tmp / "absent.csv")),
                      ("--allow-source-mismatch",)):
            with self.subTest(extra=extra):
                self.assert_refused(*base, *extra)

    def test_refusals_happen_before_any_file_read(self):
        forbidden = mock.Mock(side_effect=AssertionError("lecture de fichier avant le refus"))
        with mock.patch("simulator.cli.load_reference_ids", forbidden), \
                mock.patch("simulator.cli.verify_integrity", forbidden), \
                mock.patch("simulator.cli.JsonlPublisher", forbidden), mock.patch("simulator.cli.RunLock", forbidden):
            self.assert_refused("--mode", "synthetic", "--synthetic-patients", "2", "--replay-patients", "2")
            self.assert_refused("--mode", "synthetic", "--synthetic-patients", "500")
            self.assert_refused("--synthetic-seed", "3")
        forbidden.assert_not_called()

    def test_config_resolves_the_default_source_only_in_replay(self):
        self.assertEqual(SimulatorConfig().source_path, DEFAULT_SOURCE)
        self.assertEqual(SimulatorConfig(mode="replay").source_path, DEFAULT_SOURCE)
        explicit = Path("autre/Numerics.csv")
        self.assertEqual(SimulatorConfig(source_path=explicit).source_path, explicit)
        self.assertIsNone(SimulatorConfig(mode="synthetic", synthetic_patients=2).source_path)


# ------------------------------------------------------------------ E. référentiels et collisions

class ReferenceIdsTest(CliSyntheticBase):
    # -- T-SYN-36 ------------------------------------------------------------------------------
    def test_load_reference_ids_from_the_real_files(self):
        ids = load_reference_ids(support.REFERENCE_DIR)
        self.assertEqual(ids.device_id, {f"MON-{n:03d}" for n in range(1, 54)})
        self.assertEqual(ids.patient_id, {f"Patient_{n}" for n in range(1, 54)})
        self.assertEqual(ids.assignment_id, {f"ASG-{n:03d}" for n in range(1, 54)})
        self.assertEqual(len(ids.room_id), 53)
        self.assertTrue(all(r.startswith(("ROOM-A", "ROOM-B")) for r in ids.room_id))
        self.assertEqual(find_collisions([identity_for(k) for k in range(1, 500)], ids), {})

    def test_find_collisions_is_namespace_aware(self):
        identity = identity_for(1)              # Patient_1001, MON-501, ASG-S001, ROOM-S001
        # Les quatre valeurs présentes, mais chacune dans un AUTRE espace : aucune collision.
        crossed = ReferenceIds(device_id=frozenset({"ROOM-S001"}), patient_id=frozenset({"MON-501"}),
                               assignment_id=frozenset({"Patient_1001"}), room_id=frozenset({"ASG-S001"}))
        self.assertEqual(find_collisions([identity], crossed), {})
        same = ReferenceIds(device_id=frozenset({"MON-501"}), patient_id=frozenset({"Patient_1001"}),
                            assignment_id=frozenset({"ASG-S001"}), room_id=frozenset({"ROOM-S001"}))
        self.assertEqual(find_collisions([identity], same), {"device_id": ["MON-501"], "patient_id": ["Patient_1001"],
                                                             "assignment_id": ["ASG-S001"], "room_id": ["ROOM-S001"]})
        self.assertEqual(ID_NAMESPACES, ("device_id", "patient_id", "assignment_id", "room_id"))
        generic = SimpleNamespace(device_id="MON-007", patient_id="X", assignment_id="Y", room_id="Z")
        self.assertEqual(find_collisions([generic], load_reference_ids(support.REFERENCE_DIR)),
                         {"device_id": ["MON-007"]})


class CollisionCliTest(CliSyntheticBase):
    def add_row(self, file_name: str, row: str) -> Path:
        ref = self.reference_copy()
        with (ref / file_name).open("a", encoding="utf-8", newline="") as f:
            f.write(row)
        return ref

    def assert_collision(self, ref: Path, namespace: str, value: str):
        with self.assertLogs("simulator", level="ERROR") as logs:
            self.assertEqual(self.synthetic("--synthetic-patients", "5", "--reference-dir", str(ref)), EXIT_INVALID)
        self.assert_nothing_left()
        message = " ".join(logs.output)
        self.assertIn("collision", message)
        self.assertIn(namespace, message)
        self.assertIn(value, message)

    # -- T-SYN-34 ------------------------------------------------------------------------------
    def test_no_collision_with_the_real_references(self):
        before = reference_hashes()
        self.assertEqual(self.synthetic("--synthetic-patients", "5", "--max-ticks", "2"), EXIT_OK)
        self.assertEqual(reference_hashes(), before)

    def test_device_collision(self):
        self.assert_collision(self.add_row("devices.csv", DEVICE_ROW.format(n="503")), "device_id", "MON-503")

    def test_device_collision_through_an_assignment(self):
        ref = self.add_row("assignments.csv", "ASG-900,Patient_900,MON-504,ROOM-Z900,sequential_v1,true\n")
        self.assert_collision(ref, "device_id", "MON-504")

    def test_patient_collision(self):
        ref = self.add_row("assignments.csv", "ASG-901,Patient_1002,MON-901,ROOM-Z901,sequential_v1,true\n")
        self.assert_collision(ref, "patient_id", "Patient_1002")

    def test_assignment_collision(self):
        ref = self.add_row("assignments.csv", "ASG-S002,Patient_902,MON-902,ROOM-Z902,sequential_v1,true\n")
        self.assert_collision(ref, "assignment_id", "ASG-S002")

    def test_room_collision(self):
        self.assert_collision(self.add_row("rooms.csv", "ROOM-S001,ICU-S,Soins S,9,1,true\n"), "room_id", "ROOM-S001")

    def test_same_string_in_another_namespace_is_not_a_collision(self):
        # « MON-501 » comme chambre et « ROOM-S001 » comme appareil : espaces différents, run accepté.
        self.add_row("rooms.csv", "MON-501,ICU-S,Soins S,9,1,true\n")
        ref = self.add_row("devices.csv", 'ROOM-S001,BEDSIDE_MONITOR,SIM-MONITOR-1,"hr,pulse,resp,spo2",1,ACTIVE,true\n')
        self.assertEqual(self.synthetic("--synthetic-patients", "2", "--max-ticks", "1", "--reference-dir", str(ref)),
                         EXIT_OK)

    def test_collision_outside_the_requested_range_is_ignored(self):
        ref = self.add_row("devices.csv", DEVICE_ROW.format(n="503"))
        self.assertEqual(self.synthetic("--synthetic-patients", "2", "--max-ticks", "1", "--reference-dir", str(ref)),
                         EXIT_OK)

    # -- T-SYN-35 ------------------------------------------------------------------------------
    def test_missing_reference_files(self):
        for name in REFERENCE_FILES:
            ref = self.tmp / f"ref_sans_{name}"
            shutil.copytree(support.REFERENCE_DIR, ref)
            (ref / name).unlink()
            with self.subTest(missing=name), self.assertLogs("simulator", level="ERROR") as logs:
                self.assertEqual(self.synthetic("--synthetic-patients", "2", "--reference-dir", str(ref)), EXIT_INVALID)
                self.assert_nothing_left()
                self.assertIn(name, " ".join(logs.output))

    def test_invalid_reference_files(self):
        def variant(tag: str, name: str, transform) -> Path:
            ref = self.tmp / f"ref_{tag}"
            shutil.copytree(support.REFERENCE_DIR, ref)
            path = ref / name
            path.write_bytes(transform(path.read_text(encoding="utf-8")).encode("utf-8"))
            return ref
        cases = {
            "colonne_manquante": variant("col", "rooms.csv", lambda t: t.replace("bed_capacity", "capacity", 1)),
            "is_synthetic_faux": variant("flag", "devices.csv", lambda t: t.replace(",true\n", ",false\n", 1)),
            "cle_en_double": variant("dup", "rooms.csv", lambda t: t + t.splitlines()[1] + "\n"),
            "valeur_vide": variant("empty", "assignments.csv", lambda t: t + ",Patient_999,MON-999,ROOM-Z999,sequential_v1,true\n"),
        }
        for tag, ref in cases.items():
            with self.subTest(tag), self.assertLogs("simulator", level="ERROR"):
                self.assertEqual(self.synthetic("--synthetic-patients", "2", "--reference-dir", str(ref)), EXIT_INVALID)
                self.assert_nothing_left()
        with self.assertRaises(ReferenceDataError):
            load_reference_ids(cases["cle_en_double"])

    def test_replay_mode_does_not_need_rooms(self):
        if not support.RAW_AVAILABLE:
            self.skipTest(support.SKIP_RAW)
        ref = self.tmp / "ref_sans_rooms"
        shutil.copytree(support.REFERENCE_DIR, ref)
        (ref / "rooms.csv").unlink()
        self.assertEqual(self.cli("--reference-dir", str(ref), "--max-ticks", "1", "--speed", "1000"), EXIT_OK)


# ------------------------------------------------------------------ F. non-régression Replay

@unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
class ReplayNonRegressionTest(CliSyntheticBase):
    """T-SYN-26, T-SYN-32 : horloge et run_id fixés ; sorties comparées octet par octet. La comparaison avant et
    après l'implémentation (13 scénarios) est consignée dans reports/J2.4.3_C_VALIDATION.md, § 10."""

    def fixed_run(self, name: str, *args: str) -> tuple[bytes, dict, int]:
        runs = self.tmp / name
        with mock.patch("simulator.cli.new_run_id", lambda: support.EXAMPLE_RUN_ID), \
                mock.patch("simulator.replay.SystemClock", support.FakeClock):
            code = self.cli(*args, runs=runs)
        manifest_path = runs / f"{support.EXAMPLE_RUN_ID}.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest["liveness"]["pid"] = 0
        return (runs / f"{support.EXAMPLE_RUN_ID}.messages.jsonl").read_bytes(), manifest, code

    def test_default_explicit_mode_and_explicit_source_are_byte_identical(self):
        common = ("--loops", "2", "--max-ticks", "600", "--replay-patients", "4")
        ref_bytes, ref_manifest, code = self.fixed_run("defaut", *common)
        self.assertEqual(code, EXIT_OK)
        for name, extra in (("mode_replay", ("--mode", "replay")), ("source", ("--source", str(DEFAULT_SOURCE)))):
            with self.subTest(name):
                data, manifest, code = self.fixed_run(name, *extra, *common)
                self.assertEqual(code, EXIT_OK)
                self.assertEqual(data, ref_bytes)
                self.assertEqual(manifest, ref_manifest)
        self.assertEqual((ref_manifest["mode"], ref_manifest["synthetic"]), ("replay", None))
        self.assertEqual(ref_manifest["source"]["sha256"], support.audited_integrity().sha256)
        self.assertEqual(ref_bytes.count(b"\n"), 4 * 600)

    def test_cli_replay_matches_the_runner(self):
        """La CLI produit exactement les octets que le runner produit seul (même horloge, même run_id)."""
        from simulator.reference import load_assignments, resolve
        from simulator.replay import ReplayRunner
        data, _manifest, _ = self.fixed_run("cli", "--max-ticks", "50")
        rec = support.recordings()
        pub = support.RecordingPublisher()
        ReplayRunner(rec, resolve(rec, load_assignments(support.REFERENCE_DIR)), pub, support.audited_integrity(),
                     speed=1.0, test_mode=False, max_ticks=50, clock=support.FakeClock(),
                     run_id_factory=lambda: support.EXAMPLE_RUN_ID).run()
        expected = b"".join(f'{{"topic":"{topic}","qos":{qos},"retain":{"true" if retain else "false"},"payload":'
                            .encode("utf-8") + payload + b"}\n" for topic, payload, qos, retain in pub.messages)
        self.assertEqual(data, expected)


if __name__ == "__main__":
    unittest.main()
