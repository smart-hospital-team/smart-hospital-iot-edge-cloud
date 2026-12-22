"""Chaîne de test de l'évaluateur : simulateur, puis instance de test de l'Edge, puis évaluateur (J2.5.2-C).

Le simulateur et l'Edge sont lancés **en sous-processus**, par leurs lignes de commande : les tests de
l'évaluateur n'importent ni `simulator/` ni `edge/` (D173). Les sorties vont dans des répertoires temporaires.
"""
from __future__ import annotations

import io
import json
import os
import shutil
import subprocess
import sys
from contextlib import redirect_stdout
from pathlib import Path

from evaluator.cli import main as evaluator_main

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SCENARIOS = Path(__file__).resolve().parent / "scenarios"
REFERENCE_SCENARIOS = PROJECT_ROOT / "scenarios"
NUMERICS = PROJECT_ROOT / "data" / "raw" / "bidmc" / "Numerics.csv"
ENV = dict(os.environ, PYTHONIOENCODING="utf-8", PYTHONDONTWRITEBYTECODE="1")
SYNTHETIC_3 = ["--mode", "synthetic", "--synthetic-patients", "3", "--synthetic-seed", "42"]


def run(argv: list[str], timeout: float = 300) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, *argv], cwd=PROJECT_ROOT, env=ENV, capture_output=True, text=True,
                          encoding="utf-8", errors="replace", timeout=timeout)


def simulate(runs_dir: Path, scenario: Path, options: list[str], *, speed: str = "1000",
             output: str = "jsonl", extra: list[str] = ()) -> dict:
    """Run du simulateur ; rend les chemins de ses fichiers et son code de sortie."""
    proc = run(["-m", "simulator", *options, "--output-mode", output, "--speed", speed, "--runs-dir",
                str(runs_dir), "--scenario", str(scenario), "--log-level", "ERROR", *extra])
    (ground_truth,) = runs_dir.glob("*.scenario.json")
    run_id = ground_truth.name.removesuffix(".scenario.json")
    return {"exit": proc.returncode, "stderr": proc.stderr, "run_id": run_id, "ground_truth": ground_truth,
            "manifest": runs_dir / f"{run_id}.json", "messages": runs_dir / f"{run_id}.messages.jsonl"}


def edge_offline(messages: Path, output_root: Path) -> Path:
    """Rejeu hors ligne par l'instance de test ; rend le répertoire du run de l'Edge."""
    proc = run(["-m", "edge", "--instance", "test", "--input-jsonl", str(messages), "--output-root",
                str(output_root), "--log-level", "WARNING"])
    if proc.returncode != 0:
        raise AssertionError(f"Edge hors ligne : code {proc.returncode}\n{proc.stdout}\n{proc.stderr}")
    (directory,) = output_root.iterdir()
    return directory


def evaluate(ground_truth: Path, edge_run: Path, output: Path) -> tuple[int, dict | None, str]:
    """Évaluateur, appelé en processus (CLI) ; rend le code, le rapport et la ligne de résumé."""
    buffer = io.StringIO()
    with redirect_stdout(buffer):
        code = evaluator_main(["--ground-truth", str(ground_truth), "--edge-run", str(edge_run),
                               "--output", str(output)])
    report = json.loads(output.read_text(encoding="utf-8")) if output.exists() else None
    return code, report, buffer.getvalue()


def copy_run(sim: dict, edge_run: Path, target: Path) -> tuple[Path, Path]:
    """Copie la vérité terrain, le manifeste et le run de l'Edge, pour les modifier sans toucher aux originaux."""
    runs = target / "runs"
    runs.mkdir(parents=True)
    shutil.copy2(sim["ground_truth"], runs / sim["ground_truth"].name)
    shutil.copy2(sim["manifest"], runs / sim["manifest"].name)
    edge = target / "edge" / edge_run.name
    shutil.copytree(edge_run, edge)
    return runs / sim["ground_truth"].name, edge


def edit_json(path: Path, change) -> None:
    data = json.loads(path.read_text(encoding="utf-8"))
    change(data)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def json_lines(path: Path) -> list[dict]:
    return [json.loads(x) for x in path.read_bytes().splitlines()]


def edit_lines(path: Path, change) -> None:
    """change(liste de lignes décodées) -> liste de lignes ; réécrit le fichier JSONL de l'Edge."""
    records = change(json_lines(path))
    path.write_bytes(b"".join(json.dumps(r, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n"
                              for r in records))
