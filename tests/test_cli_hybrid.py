"""Mode Hybrid en ligne de commande (J2.4.4-B, D133 à D136).

Identifiants : reports/J2.4.4_CADRAGE.md, § 9 (T-HYB-16 à T-HYB-20). Aucun broker réel : JSONL, et faux client
paho pour le MQTT. Les tests de collision travaillent sur des COPIES temporaires des référentiels ; la classe de
base vérifie après chaque test que les vrais référentiels sont intacts (T-SYN-39). Le Replay exige data/raw.
"""
from __future__ import annotations

import json
import shutil
import unittest
import uuid
from collections import Counter, defaultdict
from unittest import mock

import support
from test_cli_synthetic import DEVICE_ROW, SEED_LOG, CliSyntheticBase, read_messages
from test_publisher import FakeClient
from simulator import cli as cli_module
from simulator.cli import EXIT_INVALID, EXIT_OK
from simulator.config import DEFAULT_SOURCE, MODE_HYBRID, ConfigError, SimulatorConfig
from simulator.contract import NAMESPACE_MESSAGE_ID, parse_utc_ms
from simulator.manifest import MODE_HYBRID as MANIFEST_MODE_HYBRID
from simulator.reference import load_assignments, resolve
from simulator.replay import ReplayRunner
from simulator.synthetic import SEED_MAX, SyntheticGenerator

L = 481
SYNTHETIC_DEVICES_7 = [f"MON-{500 + k}" for k in range(1, 8)]


def run_fields_removed(message: dict, replay_start) -> dict:
    """Message sans les champs propres au run ; event_time remplacé par son décalage depuis replay_start."""
    m = {k: v for k, v in message.items() if k not in ("run_id", "message_id", "sent_time", "event_time")}
    m["event_offset_s"] = (parse_utc_ms(message["event_time"]) - replay_start).total_seconds()
    return m


@unittest.skipUnless(support.RAW_AVAILABLE, support.SKIP_RAW)
class CliHybridBase(CliSyntheticBase):
    def hybrid(self, *args: str, runs=None) -> int:
        """Run Hybrid accéléré (--speed 1000, racine de test)."""
        return self.cli("--mode", "hybrid", "--speed", "1000", *args, runs=runs)

    def add_row(self, file_name: str, row: str):
        ref = self.reference_copy()
        with (ref / file_name).open("a", encoding="utf-8", newline="") as f:
            f.write(row)
        return ref


class HybridRunTest(CliHybridBase):
    # -- T-HYB-16 ------------------------------------------------------------------------------
    def test_hybrid_run_end_to_end(self):
        self.assertEqual(self.hybrid("--synthetic-patients", "7", "--synthetic-seed", "42"), EXIT_OK)
        manifest, lines = read_messages(self.runs)
        self.assertEqual(len(lines), 28_860)
        self.assertEqual((manifest["mode"], manifest["status"], manifest["simulator_version"]),
                         ("hybrid", "completed", "0.10.0"))
        self.assertEqual((manifest["source"]["sha256"], manifest["source"]["sha256_matches_expected"]),
                         (support.audited_integrity().sha256, True))
        selection = manifest["replay_selection"]
        self.assertEqual((selection["strategy"], selection["count"]), ("all", 53))          # défaut : tous (D133)
        synthetic = manifest["synthetic"]
        self.assertEqual((synthetic["seed"], synthetic["seed_origin"], synthetic["patients_count"]), (42, "user", 7))
        self.assertEqual([p["device_id"] for p in synthetic["patients"]], SYNTHETIC_DEVICES_7)
        self.assertEqual(manifest["expected_messages_total"], 28_860)
        self.assertEqual(manifest["plan"]["ticks_per_loop"], L)
        validator = support.schema_validator()
        kinds = Counter()
        for m in lines:
            self.assertEqual(list(validator.iter_errors(m)), [])
            self.assertEqual(m["message_id"],
                             str(uuid.uuid5(NAMESPACE_MESSAGE_ID, f"{m['run_id']}:{m['device_id']}:{m['sequence']}")))
            kinds[m["source"]["kind"]] += 1
        self.assertEqual(kinds, {"replay": 53 * L, "synthetic": 7 * L})
        self.assertEqual({m["run_id"] for m in lines}, {manifest["run_id"]})
        ticks = defaultdict(list)
        for m in lines:
            ticks[m["simulation"]["tick"]].append(m)
        expected_order = selection["device_ids"] + SYNTHETIC_DEVICES_7
        for k, group in ticks.items():
            self.assertEqual([m["device_id"] for m in group], expected_order)        # Replay, puis Synthetic
            self.assertEqual(len({m["event_time"] for m in group}), 1)
        self.assertEqual(list(self.runs.glob("*.lock")), [])

    def test_cli_hybrid_matches_the_runner(self):
        """La CLI produit exactement les octets du ReplayRunner Hybrid seul (même horloge, même run_id)."""
        runs = self.tmp / "fixe"
        with mock.patch("simulator.cli.new_run_id", lambda: support.EXAMPLE_RUN_ID), \
                mock.patch("simulator.replay.SystemClock", support.FakeClock):
            code = self.cli("--mode", "hybrid", "--synthetic-patients", "7", "--synthetic-seed", "42",
                            "--max-ticks", "50", runs=runs)
        self.assertEqual(code, EXIT_OK)
        data = (runs / f"{support.EXAMPLE_RUN_ID}.messages.jsonl").read_bytes()
        rec = support.recordings()
        pub = support.RecordingPublisher()
        ReplayRunner(rec, resolve(rec, load_assignments(support.REFERENCE_DIR)), pub, support.audited_integrity(),
                     speed=1.0, test_mode=False, max_ticks=50, clock=support.FakeClock(),
                     run_id_factory=lambda: support.EXAMPLE_RUN_ID, synthetic=SyntheticGenerator(7, 42)).run()
        expected = b"".join(f'{{"topic":"{topic}","qos":{qos},"retain":{"true" if retain else "false"},"payload":'
                            .encode("utf-8") + payload + b"}\n" for topic, payload, qos, retain in pub.messages)
        self.assertEqual(data, expected)
        self.assertEqual(data.count(b"\n"), 60 * 50)

    def test_mode_constant_matches_the_manifest(self):
        self.assertEqual(MODE_HYBRID, MANIFEST_MODE_HYBRID)


class HybridValidationTest(CliHybridBase):
    """T-HYB-17 : matrice des options (D133, D127). Tout refus donne le code 2 sans aucun artefact."""

    def test_synthetic_patients_required_and_bounded(self):
        for args in ((), ("--synthetic-patients", "0"), ("--synthetic-patients", "500"),
                     ("--synthetic-patients", "-1")):
            with self.subTest(args=args):
                self.assert_refused("--mode", "hybrid", *args)
        self.assert_parser_rejects("--mode", "hybrid", "--synthetic-patients", "abc")

    def test_invalid_seeds_refused(self):
        for seed in ("-1", str(SEED_MAX + 1)):
            with self.subTest(seed=seed):
                self.assert_refused("--mode", "hybrid", "--synthetic-patients", "2", "--synthetic-seed", seed)
        self.assert_parser_rejects("--mode", "hybrid", "--synthetic-patients", "2", "--synthetic-seed", "1.5")

    def test_synthetic_options_still_refused_in_replay(self):
        for args in (("--synthetic-patients", "2"), ("--mode", "replay", "--synthetic-seed", "1")):
            with self.subTest(args=args):
                self.assert_refused(*args)

    def test_wrong_mode_spellings_refused(self):
        for value in ("HYBRID", "Hybrid", "hybride", "replay,hybrid"):
            with self.subTest(mode=value):
                self.assert_parser_rejects("--mode", value, "--synthetic-patients", "2")

    def test_replay_selection_errors_refused(self):
        cases = {"zero": ("--replay-patients", "0"), "trop": ("--replay-patients", "54"),
                 "inconnu": ("--replay-patient-ids", "Patient_99"), "malforme": ("--replay-patient-ids", "Patient_01")}
        for tag, args in cases.items():
            with self.subTest(tag):
                runs = self.tmp / f"runs_{tag}"
                self.assertEqual(self.hybrid("--synthetic-patients", "2", *args, runs=runs), EXIT_INVALID)
                self.assert_nothing_left(runs)
        self.assert_parser_rejects("--mode", "hybrid", "--synthetic-patients", "2", "--replay-patients", "2",
                                   "--replay-patient-ids", "Patient_1")                  # options exclusives (D108)

    def test_replay_selection_accepted(self):
        self.assertEqual(self.hybrid("--synthetic-patients", "2", "--replay-patient-ids", "Patient_23,Patient_5",
                                     "--max-ticks", "2"), EXIT_OK)
        manifest, lines = read_messages(self.runs)
        self.assertEqual(manifest["replay_selection"]["patient_ids"], ["Patient_5", "Patient_23"])
        self.assertEqual([m["patient_id"] for m in lines[:4]], ["Patient_5", "Patient_23", "Patient_1001", "Patient_1002"])
        runs = self.tmp / "count"
        self.assertEqual(self.hybrid("--synthetic-patients", "3", "--replay-patients", "4", "--max-ticks", "2", runs=runs),
                         EXIT_OK)
        manifest, lines = read_messages(runs)
        self.assertEqual((manifest["replay_selection"]["strategy"], len(lines)), ("count", 2 * 7))

    def test_source_options_accepted(self):
        self.assertEqual(self.hybrid("--synthetic-patients", "2", "--replay-patients", "2", "--source",
                                     str(DEFAULT_SOURCE), "--max-ticks", "2"), EXIT_OK)
        runs = self.tmp / "derogation"
        self.assertEqual(self.hybrid("--synthetic-patients", "2", "--replay-patients", "2", "--allow-source-mismatch",
                                     "--max-ticks", "2", runs=runs), EXIT_OK)
        self.assert_refused("--mode", "hybrid", "--synthetic-patients", "2", "--source", str(self.tmp / "absent.csv"),
                            runs=self.tmp / "absent")

    def test_infinite_loop_refused_in_jsonl(self):
        self.assert_refused("--mode", "hybrid", "--synthetic-patients", "2", "--loops", "infinite")       # D79
        self.assert_refused("--mode", "hybrid", "--synthetic-patients", "2", "--loops", "infinite",
                            "--max-ticks", "5", runs=self.tmp / "plafond")

    def test_config_accepts_hybrid_only_with_consistent_options(self):
        with self.assertRaises(ConfigError):
            SimulatorConfig(mode="hybrid")                                    # K absent
        config = SimulatorConfig(mode="hybrid", synthetic_patients=7, synthetic_seed=42, replay_patients=5)
        self.assertEqual((config.mode, config.source_path, config.replay_patients, config.synthetic_patients),
                         ("hybrid", DEFAULT_SOURCE, 5, 7))


class HybridPreflightTest(CliHybridBase):
    """T-HYB-18 : contrôles préalables (D129) et leur ordre (D133, D134)."""

    def test_collisions_refused(self):
        for tag, file_name, row, namespace, value in (
                ("appareil", "devices.csv", DEVICE_ROW.format(n="503"), "device_id", "MON-503"),
                ("chambre", "rooms.csv", "ROOM-S002,ICU-S,Soins S,9,1,true\n", "room_id", "ROOM-S002")):
            with self.subTest(tag):
                ref = self.tmp / f"reference_{tag}"                          # une copie par cas
                shutil.copytree(support.REFERENCE_DIR, ref)
                with (ref / file_name).open("a", encoding="utf-8", newline="") as f:
                    f.write(row)
                runs = self.tmp / f"runs_{tag}"
                with self.assertLogs("simulator", level="ERROR") as logs:
                    code = self.hybrid("--synthetic-patients", "5", "--reference-dir", str(ref), runs=runs)
                self.assertEqual(code, EXIT_INVALID)
                self.assert_nothing_left(runs)
                self.assertIn(namespace, logs.output[-1])
                self.assertIn(value, logs.output[-1])

    def test_missing_rooms_file_refused(self):
        ref = self.tmp / "sans_rooms"
        ref.mkdir()
        for name in ("devices.csv", "assignments.csv"):
            (ref / name).write_bytes((support.REFERENCE_DIR / name).read_bytes())
        with self.assertLogs("simulator", level="ERROR") as logs:
            code = self.hybrid("--synthetic-patients", "2", "--reference-dir", str(ref))
        self.assertEqual(code, EXIT_INVALID)
        self.assert_nothing_left()
        self.assertIn("rooms.csv", " ".join(logs.output))

    def recorder(self, calls: list, name: str):
        real = getattr(cli_module, name)

        def wrapper(*args, **kwargs):
            calls.append(name)
            return real(*args, **kwargs)
        return mock.patch.object(cli_module, name, side_effect=wrapper)

    WATCHED = ("verify_integrity", "load_numerics", "load_assignments", "select_replay_patients", "load_reference_ids",
               "find_collisions", "new_seed", "SyntheticGenerator", "JsonlPublisher", "RunLock")

    def run_watched(self, *args: str) -> tuple[int, list]:
        calls: list = []
        patches = [self.recorder(calls, name) for name in self.WATCHED]
        for p in patches:
            p.start()
        try:
            code = self.hybrid(*args)
        finally:
            for p in patches:
                p.stop()
        return code, calls

    def test_preflight_order(self):
        code, calls = self.run_watched("--synthetic-patients", "2", "--replay-patients", "2", "--max-ticks", "1")
        self.assertEqual(code, EXIT_OK)
        self.assertEqual(calls, ["verify_integrity", "load_numerics", "load_assignments", "select_replay_patients",
                                 "load_reference_ids", "find_collisions", "new_seed", "SyntheticGenerator",
                                 "JsonlPublisher", "RunLock"])

    def test_replay_error_stops_before_any_synthetic_check(self):
        ref = self.add_row("devices.csv", DEVICE_ROW.format(n="502"))          # collision qui ne doit pas être vue
        with self.assertLogs("simulator", level="ERROR"):
            code, calls = self.run_watched("--synthetic-patients", "2", "--replay-patients", "54",
                                           "--reference-dir", str(ref))
        self.assertEqual(code, EXIT_INVALID)
        self.assertNotIn("load_reference_ids", calls)
        self.assertNotIn("JsonlPublisher", calls)
        self.assert_nothing_left()

    def test_collision_stops_before_seed_and_files(self):
        ref = self.add_row("devices.csv", DEVICE_ROW.format(n="502"))
        with self.assertLogs("simulator", level="ERROR"):
            code, calls = self.run_watched("--synthetic-patients", "2", "--reference-dir", str(ref))
        self.assertEqual(code, EXIT_INVALID)
        self.assertEqual(calls[-1], "find_collisions")                        # ni graine, ni générateur, ni fichier
        self.assert_nothing_left()


class HybridSeedTest(CliHybridBase):
    # -- T-HYB-19 ------------------------------------------------------------------------------
    def test_generated_seed_is_recorded_and_reproduces_the_run(self):
        args = ("--replay-patients", "2", "--synthetic-patients", "3", "--max-ticks", "20")
        with self.assertLogs("simulator", level="INFO") as logs:
            self.assertEqual(main_with_info(self, *args, runs=self.runs), EXIT_OK)
        first, first_lines = read_messages(self.runs)
        logged = [SEED_LOG.search(line) for line in logs.output if SEED_LOG.search(line)]
        self.assertEqual(len(logged), 1)
        seed, origin = int(logged[0].group(1)), logged[0].group(2)
        self.assertEqual((first["synthetic"]["seed"], first["synthetic"]["seed_origin"], origin),
                         (seed, "generated", "generated"))
        runs = self.tmp / "rejeu"
        self.assertEqual(self.hybrid(*args, "--synthetic-seed", str(seed), runs=runs), EXIT_OK)
        second, second_lines = read_messages(runs)
        self.assertEqual(second["synthetic"]["seed_origin"], "user")
        self.assertNotEqual(first["run_id"], second["run_id"])
        start1, start2 = parse_utc_ms(first["replay_start"]), parse_utc_ms(second["replay_start"])
        self.assertEqual([run_fields_removed(m, start1) for m in first_lines],
                         [run_fields_removed(m, start2) for m in second_lines])
        self.assertEqual(first["synthetic"]["patients"], second["synthetic"]["patients"])


def main_with_info(test: CliHybridBase, *args: str, runs) -> int:
    """Run Hybrid au niveau de log INFO, pour lire la graine journalisée (D128)."""
    return cli_module.main(["--runs-dir", str(runs), "--log-level", "INFO", "--mode", "hybrid", "--speed", "1000",
                            *args])


class HybridMqttTest(CliHybridBase):
    # -- T-HYB-20 ------------------------------------------------------------------------------
    def test_hybrid_over_mqtt_with_a_fake_client(self):
        client = FakeClient(early_ack=True)
        with mock.patch("simulator.publisher._default_client_factory", lambda cid: client):
            code = self.hybrid("--output-mode", "mqtt", "--replay-patients", "2", "--synthetic-patients", "2",
                               "--synthetic-seed", "42", "--max-ticks", "3")
        self.assertEqual(code, EXIT_OK)
        self.assertEqual(len(client.published), 4 * 3)
        topics = [topic for topic, *_ in client.published]
        self.assertEqual(topics[:4], [f"smart-hospital-test/v2/devices/{d}/vitals"
                                      for d in ("MON-001", "MON-002", "MON-501", "MON-502")])
        self.assertTrue(all(q == 1 and r is False for _t, _p, q, r, _mid in client.published))
        kinds = [json.loads(p)["source"]["kind"] for _t, p, *_ in client.published[:4]]
        self.assertEqual(kinds, ["replay", "replay", "synthetic", "synthetic"])
        manifest = json.loads(next(self.runs.glob("*.json")).read_text(encoding="utf-8"))
        self.assertEqual(manifest["mode"], "hybrid")
        self.assertEqual(manifest["limits"], {"max_pending": 50_000, "max_disconnected_s": 300.0,
                                              "flush_timeout_s": 10.0})          # valeurs par défaut (D101)
        self.assertEqual(manifest["stats"]["mqtt"], {"disconnections": 0, "reconnections": 0,
                                                     "failed_reconnect_attempts": 0})
        self.assertEqual(list(self.runs.glob("*.lock")), [])


if __name__ == "__main__":
    unittest.main()
