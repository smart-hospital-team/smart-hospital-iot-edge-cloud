"""Ligne de commande de l'évaluateur : python -m evaluator (J2.5.2-C, D173).

    python -m evaluator --ground-truth runs/<run_id>.scenario.json --edge-run runs/edge-test/<edge_run_id> \\
        [--output rapport.json]

Le rapport d'évaluation (evaluation_format 1) est écrit dans --output, en création exclusive : un fichier existant
n'est jamais remplacé. Une ligne de résumé est toujours écrite sur la sortie standard. Les entrées ne sont jamais
modifiées.

Codes de sortie :
- 0 : passed (évaluation complète, aucun écart) ;
- 1 : failed (évaluation complète, au moins un résultat attendu non observé ou une détection inexpliquée) ;
- 2 : not_evaluable (précondition bloquante), entrée illisible ou arguments invalides ;
- 3 : inconclusive (évaluation partielle : run interrompu ou limité, run de l'Edge non terminé).
"""
from __future__ import annotations

import argparse
import json
import platform
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from evaluator import EVALUATION_FORMAT, EVALUATOR_VERSION
from evaluator.evaluate import evaluate
from evaluator.inputs import InputError, load_inputs

EXIT_PASSED, EXIT_FAILED, EXIT_NOT_EVALUABLE, EXIT_INCONCLUSIVE = 0, 1, 2, 3
EXIT_BY_VERDICT = {"passed": EXIT_PASSED, "failed": EXIT_FAILED, "not_evaluable": EXIT_NOT_EVALUABLE,
                   "inconclusive": EXIT_INCONCLUSIVE}


def peak_rss_bytes() -> int | None:
    """Pic de mémoire résidente du processus (Windows : PeakWorkingSetSize ; POSIX : ru_maxrss), ou None."""
    try:
        if sys.platform == "win32":
            import ctypes
            from ctypes import wintypes

            class Counters(ctypes.Structure):
                _fields_ = [("cb", wintypes.DWORD), ("PageFaultCount", wintypes.DWORD),
                            ("PeakWorkingSetSize", ctypes.c_size_t), ("WorkingSetSize", ctypes.c_size_t),
                            ("QuotaPeakPagedPoolUsage", ctypes.c_size_t), ("QuotaPagedPoolUsage", ctypes.c_size_t),
                            ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                            ("QuotaNonPagedPoolUsage", ctypes.c_size_t), ("PagefileUsage", ctypes.c_size_t),
                            ("PeakPagefileUsage", ctypes.c_size_t)]

            counters = Counters()
            counters.cb = ctypes.sizeof(Counters)
            psapi, kernel32 = ctypes.WinDLL("psapi"), ctypes.WinDLL("kernel32")
            kernel32.GetCurrentProcess.restype = wintypes.HANDLE
            psapi.GetProcessMemoryInfo.argtypes = [wintypes.HANDLE, ctypes.POINTER(Counters), wintypes.DWORD]
            if psapi.GetProcessMemoryInfo(kernel32.GetCurrentProcess(), ctypes.byref(counters), counters.cb):
                return int(counters.PeakWorkingSetSize)
            return None
        import resource
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return int(peak if sys.platform == "darwin" else peak * 1024)
    except Exception:   # noqa: BLE001 : mesure facultative
        return None


def build_report(ground_truth: Path, edge_run: Path) -> dict:
    t0 = time.perf_counter()
    inputs = load_inputs(ground_truth, edge_run)
    body = evaluate(inputs)
    em = inputs.edge_manifest or {}
    gt = inputs.ground_truth
    report = {
        "evaluation_format": EVALUATION_FORMAT,
        "evaluator_version": EVALUATOR_VERSION,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "inputs": {
            "ground_truth": {"file": inputs.ground_truth_path.name, "sha256": inputs.ground_truth_sha256,
                             "status": gt.get("status"), "run_id": gt.get("run_id"),
                             "run_status": gt.get("run_status"), "mode": gt.get("mode"), "speed": gt.get("speed"),
                             "simulator_version": gt.get("simulator_version"), "scenario": gt.get("scenario")},
            "simulator_manifest": None if inputs.manifest is None else {
                "file": inputs.manifest_path.name, "sha256": inputs.manifest_sha256,
                "status": inputs.manifest.get("status"),
                "incomplete_reasons": inputs.manifest.get("incomplete_reasons")},
            "edge_run": {"directory": inputs.edge_dir.name, "edge_run_id": em.get("edge_run_id"),
                         "edge_version": em.get("edge_version"), "status": em.get("status"),
                         "instance": (em.get("config") or {}).get("instance"), "input": inputs.input_type,
                         "files": inputs.edge_files},
        },
    }
    report.update(body)
    report["performance"] = {"duration_s": round(time.perf_counter() - t0, 3), "records_read": len(inputs.records),
                             "peak_rss_bytes": peak_rss_bytes(), "python": platform.python_version()}
    return report


def summary_line(report: dict) -> str:
    s = report.get("summary") or {}
    v = s.get("by_verdict") or {}
    runs = s.get("run_checks") or {}
    ok = sum(1 for x in runs.values() if x == "observed")
    return (f"evaluation verdict={report['verdict']} status={report['evaluation_status']} events={s.get('events', 0)} "
            f"observed={v.get('observed', 0)} not_observed={v.get('not_observed', 0)} "
            f"not_detectable={v.get('not_detectable', 0)} run_checks={ok}/{len(runs)}")


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="python -m evaluator",
                                description="Évaluation d'un run avec scénario : vérité terrain du simulateur "
                                            "confrontée aux sorties de l'instance de test de l'Edge (D173).")
    p.add_argument("--version", action="version", version=f"%(prog)s {EVALUATOR_VERSION}")
    p.add_argument("--ground-truth", type=Path, required=True, help="runs/<run_id>.scenario.json (statut final)")
    p.add_argument("--edge-run", type=Path, required=True, help="répertoire d'un run de l'instance de test de l'Edge")
    p.add_argument("--output", type=Path, default=None,
                   help="fichier du rapport (création exclusive : jamais remplacé)")
    args = p.parse_args(argv)
    if args.output is not None and args.output.exists():
        print(f"evaluation : {args.output} existe déjà ; il n'est jamais remplacé", file=sys.stderr)
        return EXIT_NOT_EVALUABLE
    try:
        report = build_report(args.ground_truth, args.edge_run)
    except InputError as exc:
        print(f"evaluation : entrée illisible : {exc}", file=sys.stderr)
        return EXIT_NOT_EVALUABLE
    if args.output is not None:
        with open(args.output, "x", encoding="utf-8") as f:
            f.write(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(summary_line(report) + (f" output={args.output}" if args.output else ""), flush=True)
    return EXIT_BY_VERDICT[report["verdict"]]
