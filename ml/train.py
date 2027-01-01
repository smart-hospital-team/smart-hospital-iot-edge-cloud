"""Entraînement, évaluation et export du modèle : python -m ml.train [options] (ml/README.md).

Étapes :
1. Silver locale depuis Numerics.csv, puis features par fenêtre, ligne de base du patient comprise
   (docs/ml_features.md).
2. Séparation par patient : entraînement et test. Les enregistrements anormaux sur toute leur durée
   (ATYPICAL_RECORDINGS, relevés par l'audit) sont mis à part : ils ne servent pas de référence du « normal ».
3. Isolation Forest (modèle livré) et score z robuste (référence), entraînés sans étiquette sur les fenêtres
   éligibles des patients d'entraînement.
4. Seuil : quantile (1 - taux d'alerte) des scores hors échantillon d'une validation croisée par patient
   (GroupKFold) sur les patients d'entraînement.
5. Évaluation sur le jeu de test, étiqueté par injection d'anomalies (ml/inject.py), et contrôles naturels sur les
   enregistrements atypiques (Patient_13 : RESP = 0 ; hypoxémie et tachycardie persistantes).
6. Stabilité : étapes 2 à 5 répétées avec d'autres graines (--repeat).
7. Export : modèle MLflow pyfunc (ml/artifacts/model/), rapport (report.json, report.md), run MLflow.
"""
from __future__ import annotations

import argparse
import json
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from sklearn.model_selection import GroupKFold

from ml import ML_VERSION
from ml.data import NUMERICS_CSV, NUMERICS_SHA256, ROOT, load_silver
from ml.evaluation import (atypical_check, build_eval_set, evaluate, natural_check, patient_unit,
                           split_patients)
from ml.features import build_window_features
from ml.inject import KINDS
from ml.models import IsolationForestScorer, RobustZScorer
from ml.rules import RULES_SOURCE, RULES_VERSION, apply_rules
from ml.spec import (BASELINE_SECONDS, FEATURE_COLUMNS, FEATURE_SPEC_VERSION, MIN_BASE_VALID, SLIDE_SECONDS,
                     WINDOW_SECONDS)

DEFAULT_OUTPUT = ROOT / "ml" / "artifacts"
PYFUNC_FILE = Path(__file__).resolve().parent / "pyfunc_model.py"
MODEL_NAME = "vitals_anomaly"
DELIVERED = "isolation_forest"
RULES = "news2_rules"
COMBINED = "model_or_rules"
LABELS = {"isolation_forest": "Isolation Forest (modèle livré)", "robust_z": "score z robuste (référence)",
          RULES: "règles NEWS2", COMBINED: "modèle OU règles"}
STABILITY_METRICS = ("alert_rate_clean", "precision", "recall", "f1", "roc_auc", "episode_recall",
                     "atypical_flagged")


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="python -m ml.train", description=__doc__.split("\n")[0])
    p.add_argument("--seed", type=int, default=42, help="graine (séparation, injections, forêt) ; défaut 42")
    p.add_argument("--alert-rate", type=float, default=0.02,
                   help="part visée de fenêtres d'origine signalées (validation croisée) ; défaut 0.02")
    p.add_argument("--folds", type=int, default=5, help="plis de la validation croisée du seuil ; défaut 5")
    p.add_argument("--episodes-per-kind", type=int, default=2,
                   help="épisodes injectés par patient et par type d'anomalie ; défaut 2")
    p.add_argument("--n-estimators", type=int, default=300)
    p.add_argument("--max-samples", type=int, default=256)
    p.add_argument("--repeat", type=int, default=5,
                   help="graines évaluées pour la stabilité (seed, seed+1, …) ; 0 pour ne pas répéter ; défaut 5")
    p.add_argument("--output", type=Path, default=DEFAULT_OUTPUT, help="dossier des sorties ; défaut ml/artifacts")
    p.add_argument("--tracking-uri", default=None,
                   help="suivi MLflow ; défaut sqlite:///<output>/mlflow.db")
    p.add_argument("--experiment", default="smart-hospital-vitals-anomaly")
    p.add_argument("--no-mlflow", action="store_true", help="ne pas créer de run MLflow (le modèle est exporté)")
    args = p.parse_args(argv)
    if not 0 < args.alert_rate < 1:
        p.error("--alert-rate doit être compris entre 0 et 1")
    if args.folds < 2:
        p.error("--folds doit valoir au moins 2")
    if args.repeat < 0:
        p.error("--repeat doit être positif ou nul")
    return args


def matrix(frame: pd.DataFrame) -> np.ndarray:
    return frame[list(FEATURE_COLUMNS)].to_numpy(dtype="float64")


def library_versions() -> dict[str, str]:
    import mlflow
    import sklearn
    return {"scikit-learn": sklearn.__version__, "pandas": pd.__version__, "numpy": np.__version__,
            "joblib": joblib.__version__, "mlflow": mlflow.__version__}


def scorer_factories(args: argparse.Namespace, seed: int) -> dict:
    return {
        "isolation_forest": lambda: IsolationForestScorer(n_estimators=args.n_estimators,
                                                          max_samples=args.max_samples, random_state=seed),
        "robust_z": RobustZScorer,
    }


def calibrate(make_scorer, reference: pd.DataFrame, *, alert_rate: float, folds: int) -> float:
    """Seuil = quantile (1 - alert_rate) des scores hors échantillon, plis par unité de patients (patient_unit)."""
    groups = reference["patient_id"].map(patient_unit).to_numpy()
    out_of_fold = np.empty(len(reference))
    for fit_rows, held_rows in GroupKFold(n_splits=folds).split(reference, groups=groups):
        scorer = make_scorer().fit(matrix(reference.iloc[fit_rows]))
        out_of_fold[held_rows] = scorer.score(matrix(reference.iloc[held_rows]))
    return float(np.quantile(out_of_fold, 1 - alert_rate))


def evaluate_split(silver: pd.DataFrame, features: pd.DataFrame, args: argparse.Namespace, seed: int) -> dict:
    """Séparation, calibration, entraînement et évaluation pour une graine."""
    split = split_patients(silver["patient_id"], seed=seed)
    reference = features[features["eligible"] & features["patient_id"].isin(split["train"])]
    test = build_eval_set(silver, features, split["test"], episodes_per_kind=args.episodes_per_kind, seed=seed + 2)
    atypical = features[features["eligible"] & features["patient_id"].isin(split["atypical"])]
    results, models = {}, {}
    for name, make in scorer_factories(args, seed).items():
        threshold = calibrate(make, reference, alert_rate=args.alert_rate, folds=args.folds)
        model = make().fit(matrix(reference))
        test_scores = model.score(matrix(test))
        atypical_scores = model.score(matrix(atypical))
        results[name] = {
            "threshold": threshold,
            "test": evaluate(test, test_scores, threshold),
            "atypical": atypical_check(atypical, atypical_scores, threshold),
        }
        models[name] = {"model": model, "test_scores": test_scores, "atypical_scores": atypical_scores}

    # Couche de règles NEWS2 (ml/rules.py), seule puis combinée au modèle livré : alerte si l'un OU l'autre signale.
    delivered = models[DELIVERED]
    ml_test = delivered["test_scores"] >= results[DELIVERED]["threshold"]
    ml_atypical = delivered["atypical_scores"] >= results[DELIVERED]["threshold"]
    rule_test = apply_rules(test)["rule_alert"].fillna(False).to_numpy(dtype=bool)
    rule_atypical = apply_rules(atypical)["rule_alert"].fillna(False).to_numpy(dtype=bool)
    for name, flag_test, flag_atypical in ((RULES, rule_test, rule_atypical),
                                           (COMBINED, ml_test | rule_test, ml_atypical | rule_atypical)):
        results[name] = {"threshold": None,
                         "test": evaluate(test, flag_test.astype("float64"), 0.5),
                         "atypical": atypical_check(atypical, flag_atypical.astype("float64"), 0.5)}
    return {"split": split, "reference": reference, "test": test, "results": results, "models": models}


def summary_metrics(result: dict) -> dict:
    test = result["test"]
    kinds = [k for k in test["by_kind"] if KINDS[k].family == "physiological"]
    return {
        "alert_rate_clean": test["alert_rate_clean"], "precision": test["precision"], "recall": test["recall"],
        "f1": test["f1"], "roc_auc": test["roc_auc"],
        "episode_recall": float(np.mean([test["by_kind"][k]["episode_recall"] for k in kinds])),
        "atypical_flagged": float(np.mean([a["flagged"] for a in result["atypical"].values()])),
    }


def stability(silver: pd.DataFrame, features: pd.DataFrame, args: argparse.Namespace, first: dict) -> dict:
    """Moyenne, écart type, minimum et maximum des métriques sur args.repeat graines (la première est déjà faite)."""
    if args.repeat <= 1:
        return {}
    runs = [first] + [evaluate_split(silver, features, args, args.seed + i)["results"] for i in range(1, args.repeat)]
    out = {"seeds": [args.seed + i for i in range(args.repeat)]}
    for name in first:
        table = pd.DataFrame([summary_metrics(r[name]) for r in runs])
        out[name] = {m: {"mean": float(table[m].mean()), "std": float(table[m].std(ddof=1)),
                         "min": float(table[m].min()), "max": float(table[m].max())} for m in STABILITY_METRICS}
    return out


def run(args: argparse.Namespace) -> dict:
    silver = load_silver()
    features = build_window_features(silver)
    main = evaluate_split(silver, features, args, args.seed)
    split, results = main["split"], main["results"]

    model = main["models"][DELIVERED]["model"]
    threshold = results[DELIVERED]["threshold"]
    p13 = features[features["eligible"] & (features["patient_id"] == "Patient_13")]
    natural = natural_check(silver, p13, model.score(matrix(p13)), threshold)

    test = main["test"]
    clean = test["label"].to_numpy() == 0
    per_patient = (pd.Series(main["models"][DELIVERED]["test_scores"][clean] >= threshold,
                             index=test.loc[clean, "patient_id"].to_numpy())
                   .groupby(level=0).mean().sort_values(ascending=False))

    return {
        "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "ml_version": ML_VERSION,
        "feature_spec_version": FEATURE_SPEC_VERSION,
        "rules": {"version": RULES_VERSION, "source": RULES_SOURCE},
        "source": {"file": str(NUMERICS_CSV.relative_to(ROOT)), "sha256": NUMERICS_SHA256},
        "parameters": {
            "seed": args.seed, "alert_rate": args.alert_rate, "folds": args.folds,
            "episodes_per_kind": args.episodes_per_kind, "window_seconds": WINDOW_SECONDS,
            "slide_seconds": SLIDE_SECONDS, "baseline_seconds": BASELINE_SECONDS,
            "min_base_valid": MIN_BASE_VALID, "n_features": len(FEATURE_COLUMNS), **model.params,
        },
        "split": split,
        "sizes": {"train_windows": int(len(main["reference"])), "test_windows": int(len(test)),
                  "eligible_windows": int(features["eligible"].sum()), "windows": int(len(features))},
        "anomaly_kinds": {k.name: {"family": k.family, "catalog_id": k.catalog_id, "description": k.description}
                          for k in KINDS.values()},
        "results": {name: {"threshold": r["threshold"], "test": r["test"]} for name, r in results.items()},
        "natural_check": natural,
        "atypical_recordings": {name: r["atypical"] for name, r in results.items()},
        "test_alert_rate_by_patient": {k: float(v) for k, v in per_patient.items()},
        "stability": stability(silver, features, args, results),
        "libraries": library_versions(),
        "_model": model,
        "_example": main["reference"][list(FEATURE_COLUMNS)].head(5).reset_index(drop=True),
    }


def model_kwargs(report: dict, workdir: Path) -> dict:
    """Arguments communs de mlflow.pyfunc.save_model et log_model."""
    return pyfunc_kwargs(report["_model"], report["results"][DELIVERED]["threshold"], report["_example"],
                         report["libraries"], workdir)


def pyfunc_kwargs(model: IsolationForestScorer, threshold: float, example: pd.DataFrame, libs: dict[str, str],
                  workdir: Path) -> dict:
    from mlflow.models import infer_signature

    workdir.mkdir(parents=True, exist_ok=True)
    estimator_path = workdir / "estimator.joblib"
    config_path = workdir / "config.json"
    joblib.dump(model.estimator, estimator_path)
    config_path.write_text(json.dumps({
        "feature_columns": list(FEATURE_COLUMNS), "threshold": threshold,
        "feature_spec_version": FEATURE_SPEC_VERSION, "ml_version": ML_VERSION,
    }, indent=2), encoding="utf-8")
    scores = model.score(example.to_numpy(dtype="float64"))
    output = pd.DataFrame({"anomaly_score": scores, "is_anomaly": scores >= threshold})
    return dict(
        python_model=str(PYFUNC_FILE),
        artifacts={"estimator": str(estimator_path), "config": str(config_path)},
        signature=infer_signature(example, output),
        input_example=example,
        pip_requirements=[f"{name}=={libs[name]}" for name in ("scikit-learn", "pandas", "numpy", "joblib")],
    )


def export(report: dict, args: argparse.Namespace) -> Path:
    import mlflow

    out = args.output
    out.mkdir(parents=True, exist_ok=True)
    model_dir = out / "model"
    if model_dir.exists():
        shutil.rmtree(model_dir)
    mlflow.pyfunc.save_model(path=str(model_dir), **model_kwargs(report, out / "build"))

    public = {k: v for k, v in report.items() if not k.startswith("_")}
    (out / "report.json").write_text(json.dumps(public, indent=2, ensure_ascii=False), encoding="utf-8")
    (out / "report.md").write_text(render_markdown(public), encoding="utf-8")
    return model_dir


def log_to_mlflow(report: dict, args: argparse.Namespace) -> str:
    import mlflow

    out = args.output.resolve()
    mlflow.set_tracking_uri(args.tracking_uri or f"sqlite:///{(out / 'mlflow.db').as_posix()}")
    if mlflow.get_experiment_by_name(args.experiment) is None:
        mlflow.create_experiment(args.experiment, artifact_location=(out / "mlruns").as_uri())
    mlflow.set_experiment(args.experiment)
    with mlflow.start_run(run_name=f"{DELIVERED}-seed{args.seed}") as active:
        mlflow.log_params({**report["parameters"], "ml_version": report["ml_version"],
                           "feature_spec_version": report["feature_spec_version"],
                           "rules_version": report["rules"]["version"],
                           "threshold": report["results"][DELIVERED]["threshold"],
                           "source_sha256": report["source"]["sha256"],
                           "train_windows": report["sizes"]["train_windows"],
                           "n_train_patients": len(report["split"]["train"]),
                           "atypical_recordings": ",".join(report["split"]["atypical"])})
        for name, result in report["results"].items():
            prefix = "" if name == DELIVERED else f"{name}."
            r = result["test"]
            mlflow.log_metrics({f"{prefix}test.{m}": r[m] for m in
                                ("precision", "recall", "f1", "roc_auc", "average_precision", "alert_rate_clean")})
            for kind, rk in r["by_kind"].items():
                mlflow.log_metrics({f"{prefix}test.{kind}.recall": rk["recall"],
                                    f"{prefix}test.{kind}.episode_recall": rk["episode_recall"]})
            mlflow.log_metrics({f"{prefix}atypical.{pid}.flagged": a["flagged"]
                                for pid, a in report["atypical_recordings"][name].items()})
            for metric, values in report["stability"].get(name, {}).items():
                mlflow.log_metrics({f"{prefix}stability.{metric}.mean": values["mean"],
                                    f"{prefix}stability.{metric}.std": values["std"]})
        mlflow.log_artifact(str(out / "report.json"))
        mlflow.log_artifact(str(out / "report.md"))
        mlflow.pyfunc.log_model(name="model", **model_kwargs(report, out / "build"))
        return active.info.run_id


def _pct(x) -> str:
    return "—" if x is None else f"{100 * x:.1f} %"


def render_markdown(report: dict) -> str:
    r_if = report["results"][DELIVERED]
    p = report["parameters"]
    lines = [
        "# Rapport d'entraînement du modèle de détection d'anomalies",
        "",
        f"Généré le {report['created_at']} par `python -m ml.train` (ml {report['ml_version']}, "
        f"spécification des features {report['feature_spec_version']}).",
        "",
        "> Anomalies d'évaluation **injectées** (valeurs de conception de test, non cliniques). "
        "Le seuil est **statistique** : il vise un taux d'alerte sur des données d'origine, et n'a aucune valeur clinique.",
        "",
        "## Données",
        "",
        f"- Source : `{report['source']['file']}` (SHA-256 `{report['source']['sha256'][:12]}…`)",
        f"- Fenêtres évaluées de {p['window_seconds']} s, pas de {p['slide_seconds']} s ; ligne de base du patient : "
        f"les {p['baseline_seconds']} s précédentes, {p['min_base_valid']} s valides au moins ; "
        f"{p['n_features']} features",
        f"- Fenêtres : {report['sizes']['eligible_windows']} éligibles sur {report['sizes']['windows']}",
        f"- Patients : {len(report['split']['train'])} en entraînement, {len(report['split']['test'])} en test, "
        f"{len(report['split']['atypical'])} atypiques (mis à part, contrôle naturel)",
        f"- Test : {', '.join(report['split']['test'])}",
        f"- Atypiques : {', '.join(report['split']['atypical'])}",
        f"- Fenêtres d'entraînement : {report['sizes']['train_windows']} (sans étiquette)",
        f"- Seuil : quantile {1 - p['alert_rate']:.2f} des scores hors échantillon d'une validation croisée "
        f"à {p['folds']} plis par patient, sur les patients d'entraînement",
        f"- Règles : {report['rules']['source']} (version {report['rules']['version']}), alerte si un paramètre "
        "vaut 3 points. Plages publiées, **non validées cliniquement pour ce projet** (D39)",
        "",
        f"## Résultats sur le jeu de test (graine {p['seed']})",
        "",
        "| Modèle | Seuil | Alertes sur données d'origine | Précision | Rappel | F1 | ROC-AUC | PR-AUC |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for name, result in report["results"].items():
        t = result["test"]
        threshold = "—" if result["threshold"] is None else f"{result['threshold']:.4f}"
        auc = ("—", "—") if result["threshold"] is None else (f"{t['roc_auc']:.3f}", f"{t['average_precision']:.3f}")
        lines.append(f"| {LABELS.get(name, name)} | {threshold} | {_pct(t['alert_rate_clean'])} | "
                     f"{_pct(t['precision'])} | {_pct(t['recall'])} | {_pct(t['f1'])} | {auc[0]} | {auc[1]} |")
    lines += [
        "",
        f"Fenêtres de test : {r_if['test']['n_windows_negative']} d'origine (négatives), "
        f"{r_if['test']['n_windows_positive']} d'épisodes injectés (positives). La précision dépend de ce rapport. "
        "Les règles donnent une alerte oui ou non, sans score : ROC-AUC et PR-AUC ne s'appliquent pas.",
        "",
        "## Par type d'anomalie (test, rappel par épisode)",
        "",
        "| Type | Famille | Catalogue | Injection | Isolation Forest : fenêtres | Isolation Forest : épisodes | "
        "ROC-AUC | Règles NEWS2 : épisodes | Modèle OU règles : épisodes |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    rules_kind = report["results"].get(RULES, {}).get("test", {}).get("by_kind", {})
    both_kind = report["results"].get(COMBINED, {}).get("test", {}).get("by_kind", {})
    for kind, rk in r_if["test"]["by_kind"].items():
        info = report["anomaly_kinds"][kind]
        lines.append(f"| {kind} | {info['family']} | {info['catalog_id']} | {info['description']} | "
                     f"{_pct(rk['recall'])} | {_pct(rk['episode_recall'])} ({rk['n_episodes']}) | "
                     f"{rk['roc_auc']:.3f} | {_pct(rules_kind.get(kind, {}).get('episode_recall'))} | "
                     f"{_pct(both_kind.get(kind, {}).get('episode_recall'))} |")
    stab = report.get("stability") or {}
    if stab:
        labels = {"alert_rate_clean": "Alertes sur données d'origine", "precision": "Précision",
                  "recall": "Rappel (fenêtres)", "f1": "F1", "roc_auc": "ROC-AUC",
                  "episode_recall": "Rappel (épisodes physiologiques)",
                  "atypical_flagged": "Fenêtres atypiques signalées"}
        lines += [
            "",
            f"## Stabilité sur {len(stab['seeds'])} graines ({', '.join(map(str, stab['seeds']))})",
            "",
            "Chaque graine change la séparation des patients, les épisodes injectés et la forêt.",
            "",
            "| Métrique | Isolation Forest : moyenne ± écart type (min – max) | z robuste | règles NEWS2 | "
            "modèle OU règles |",
            "|---|---|---|---|---|",
        ]
        for metric, label in labels.items():
            ratio = metric != "roc_auc"
            fmt = (lambda v: f"{100 * v:.1f} %") if ratio else (lambda v: f"{v:.3f}")
            spread = (lambda v: f"{100 * v:.1f}") if ratio else (lambda v: f"{v:.3f}")
            a = stab[DELIVERED][metric]
            cells = []
            for name in ("robust_z", RULES, COMBINED):
                v = stab.get(name, {}).get(metric)
                scoreless = metric == "roc_auc" and name in (RULES, COMBINED)
                cells.append("—" if v is None or scoreless else f"{fmt(v['mean'])} ± {spread(v['std'])}")
            lines.append(f"| {label} | {fmt(a['mean'])} ± {spread(a['std'])} ({fmt(a['min'])} – {fmt(a['max'])}) | "
                         + " | ".join(cells) + " |")
    n = report["natural_check"]
    lines += [
        "",
        "## Contrôle naturel : Patient_13",
        "",
        f"Condition : {n['condition']}. Patient jamais vu à l'entraînement.",
        "",
        f"- Fenêtres dans l'épisode : {n['n_windows_in_episode']}, signalées : {_pct(n['flagged_in_episode'])}",
        f"- Autres fenêtres éligibles : {n['n_windows_outside']}, signalées : {_pct(n['flagged_outside'])}",
        "",
        "## Contrôle naturel : enregistrements atypiques",
        "",
        "Anormaux sur toute leur durée selon l'audit des sources (relevé descriptif, sans diagnostic). "
        "Jamais vus à l'entraînement ni au calcul du seuil.",
        "",
        "| Patient | Relevé de l'audit | Fenêtres | Isolation Forest | Règles NEWS2 | Modèle OU règles |",
        "|---|---|---|---|---|---|",
    ]
    atyp = report["atypical_recordings"]
    for pid, a in atyp[DELIVERED].items():
        lines.append(f"| {pid} | {a['reason']} | {a['n_windows']} | {_pct(a['flagged'])} | "
                     f"{_pct(atyp.get(RULES, {}).get(pid, {}).get('flagged'))} | "
                     f"{_pct(atyp.get(COMBINED, {}).get(pid, {}).get('flagged'))} |")
    lines += [
        "",
        "## Taux d'alerte par patient de test (fenêtres d'origine)",
        "",
        "| Patient | Fenêtres signalées |",
        "|---|---|",
    ]
    lines += [f"| {pid} | {_pct(rate)} |" for pid, rate in report["test_alert_rate_by_patient"].items()]
    lines += ["", "## Versions", ""]
    lines += [f"- {name} {version}" for name, version in report["libraries"].items()]
    return "\n".join(lines) + "\n"


def main(argv=None) -> int:
    args = parse_args(argv)
    report = run(args)
    model_dir = export(report, args)
    print(f"modèle exporté : {model_dir}")
    print(f"rapport : {args.output / 'report.md'}")
    if not args.no_mlflow:
        run_id = log_to_mlflow(report, args)
        print(f"run MLflow : {run_id} (expérience {args.experiment})")
    r = report["results"][DELIVERED]["test"]
    print(f"test : précision {r['precision']:.3f}, rappel {r['recall']:.3f}, F1 {r['f1']:.3f}, "
          f"ROC-AUC {r['roc_auc']:.3f}, alertes sur données d'origine {r['alert_rate_clean']:.3f}")
    stab = report["stability"].get(DELIVERED)
    if stab:
        print(f"stabilité ({len(report['stability']['seeds'])} graines) : rappel {stab['recall']['mean']:.3f} "
              f"± {stab['recall']['std']:.3f}, alertes {stab['alert_rate_clean']['mean']:.3f} "
              f"± {stab['alert_rate_clean']['std']:.3f}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
