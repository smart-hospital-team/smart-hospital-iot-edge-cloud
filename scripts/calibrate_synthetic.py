"""Calibration du générateur Synthetic (J2.4.3-A) : statistiques descriptives comparées à Numerics.csv.

Le générateur ne lit jamais Numerics.csv. Ce script le lit (optionnellement, en LECTURE SEULE) pour
recalculer les cibles, puis mesure les mêmes statistiques sur des séries synthétiques, avec les mêmes
définitions et des fenêtres de même durée (481 s). Aucun fichier n'est écrit, sauf --json.

Usage :
    python scripts/calibrate_synthetic.py [--numerics data/raw/bidmc/Numerics.csv]
        [--seeds 11 22 33] [--patients 50] [--ticks 3367] [--window 481]
        [--set hr_sd=1.1,0.75 --set drift.hr=1.5 ...] [--json FICHIER]

--set modifie un paramètre de PopulationParams pour explorer la calibration (les valeurs retenues
sont ensuite figées dans simulator/synthetic.py) ; « drift.x » et « regimes.x » visent les sous-blocs.
"""
from __future__ import annotations

import argparse
import csv
import dataclasses
import json
import math
import statistics as st
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from simulator.synthetic import (DEFAULT_POPULATION, GENERATOR_VERSION, REGIME_VARIATION,  # noqa: E402
                                 PopulationParams, SyntheticSeries)

SIGNALS = ("hr", "pulse", "resp", "spo2")
PAIRS = (("hr", "pulse"), ("hr", "resp"), ("hr", "spo2"), ("resp", "spo2"))


# ------------------------------------------------------------------ statistiques élémentaires

def quantile(values, p):
    v = sorted(values)
    if not v:
        return float("nan")
    k = (len(v) - 1) * p
    lo, hi = math.floor(k), math.ceil(k)
    return v[lo] + (v[hi] - v[lo]) * (k - lo)


def ac1(series):
    """Autocorrélation de rang 1 (série centrée) ; None si la série est constante."""
    if len(series) < 3:
        return None
    m = st.fmean(series)
    den = sum((x - m) ** 2 for x in series)
    if den == 0:
        return None
    return sum((series[i] - m) * (series[i - 1] - m) for i in range(1, len(series))) / den


def corr(xs, ys):
    if len(xs) < 3 or st.pstdev(xs) == 0 or st.pstdev(ys) == 0:
        return None
    return st.correlation(xs, ys)


def window_stats(rows):
    """Statistiques d'une fenêtre : rows = liste de dict signal -> int | None."""
    out = {"mean": {}, "sd": {}, "ac1": {}, "unchanged": {}, "absdiff": {}, "corr": {}}
    for s in SIGNALS:
        v = [r[s] for r in rows if r[s] is not None]
        if len(v) > 10:
            out["mean"][s] = st.fmean(v)
            out["sd"][s] = st.pstdev(v)
            out["ac1"][s] = ac1(v)
        pairs = [(rows[i - 1][s], rows[i][s]) for i in range(1, len(rows))
                 if rows[i - 1][s] is not None and rows[i][s] is not None]
        out["unchanged"][s] = (sum(1 for a, b in pairs if a == b), len(pairs))
        out["absdiff"][s] = [abs(b - a) for a, b in pairs]
    for a, b in PAIRS:
        both = [(r[a], r[b]) for r in rows if r[a] is not None and r[b] is not None]
        out["corr"][f"{a}/{b}"] = corr([x for x, _ in both], [y for _, y in both]) if both else None
    hrp = [abs(r["hr"] - r["pulse"]) for r in rows if r["hr"] is not None and r["pulse"] is not None]
    out["hr_pulse_absdiff"] = hrp
    sp = [r["spo2"] for r in rows if r["spo2"] is not None]
    out["spo2_100"] = (sum(1 for x in sp if x == 100), len(sp))
    out["spo2_ge95"] = (sum(1 for x in sp if x >= 95), len(sp))
    return out


def summarize(windows, first_windows):
    """windows : toutes les fenêtres ; first_windows : une fenêtre par patient (moyennes entre patients)."""
    res = {}
    for s in SIGNALS:
        means = [w["mean"][s] for w in first_windows if s in w["mean"]]
        sds = [w["sd"][s] for w in windows if s in w["sd"]]
        acs = [w["ac1"][s] for w in windows if w["ac1"].get(s) is not None]
        unchanged = sum(w["unchanged"][s][0] for w in windows), sum(w["unchanged"][s][1] for w in windows)
        diffs = [d for w in windows for d in w["absdiff"][s]]
        res[s] = {
            "means_p10": quantile(means, .1), "means_p50": quantile(means, .5), "means_p90": quantile(means, .9),
            "means_sd": st.pstdev(means), "means_min": min(means), "means_max": max(means),
            "sd_p10": quantile(sds, .1), "sd_p50": quantile(sds, .5), "sd_p90": quantile(sds, .9),
            "ac1_p10": quantile(acs, .1), "ac1_p50": quantile(acs, .5),
            "unchanged_share": unchanged[0] / unchanged[1] if unchanged[1] else float("nan"),
            "absdiff_p95": quantile(diffs, .95), "absdiff_p99": quantile(diffs, .99),
        }
    for a, b in PAIRS:
        key = f"{a}/{b}"
        intra = [w["corr"][key] for w in windows if w["corr"][key] is not None]
        ma = [w["mean"][a] for w in first_windows if a in w["mean"] and b in w["mean"]]
        mb = [w["mean"][b] for w in first_windows if a in w["mean"] and b in w["mean"]]
        res[f"corr_{key}"] = {"intra_p50": quantile(intra, .5), "means": corr(ma, mb)}
    md = [abs(w["mean"]["hr"] - w["mean"]["pulse"]) for w in first_windows if "hr" in w["mean"] and "pulse" in w["mean"]]
    res["mean_hr_minus_pulse"] = {"p50": quantile(md, .5), "p90": quantile(md, .9)}
    hrp = [d for w in windows for d in w["hr_pulse_absdiff"]]
    res["hr_pulse_absdiff"] = {"p50": quantile(hrp, .5), "p90": quantile(hrp, .9), "equal_share":
                               sum(1 for d in hrp if d == 0) / len(hrp)}
    n100 = sum(w["spo2_100"][0] for w in windows), sum(w["spo2_100"][1] for w in windows)
    n95 = sum(w["spo2_ge95"][0] for w in windows), sum(w["spo2_ge95"][1] for w in windows)
    spm = [w["mean"]["spo2"] for w in first_windows if "spo2" in w["mean"]]
    res["spo2_ceiling"] = {"share_100": n100[0] / n100[1], "share_ge95": n95[0] / n95[1],
                   "patients_mean_ge95": sum(1 for m in spm if m >= 95) / len(spm),
                   "patients_mean_le93": sum(1 for m in spm if m <= 93) / len(spm)}
    return res


# ------------------------------------------------------------------ sources

def numerics_windows(path: Path):
    by = {}
    with path.open(newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        next(reader)
        for row in reader:
            vals = [None if x.strip() == "" else round(float(x)) for x in row[2:6]]
            by.setdefault(row[0], []).append(dict(zip(SIGNALS, vals)))
    windows = [window_stats(rows) for rows in by.values()]
    return windows, windows, {"patients": len(by)}


def synthetic_windows(population: PopulationParams, seeds, patients, ticks, window):
    windows, first, regimes = [], [], {"ticks": 0, "variation": 0, "durations": {"stable": [], "variation": []}}
    nulls = negatives = above_100 = 0
    for seed in seeds:
        for k_s in range(1, patients + 1):
            series = SyntheticSeries(seed, k_s, population=population)
            rows, current, run = [], None, 0
            for _ in range(ticks):
                regime = series.regime
                if regime != current:
                    if current is not None:
                        regimes["durations"][current].append(run)
                    current, run = regime, 0
                run += 1
                regimes["ticks"] += 1
                regimes["variation"] += regime == REGIME_VARIATION
                v = series.next_vitals()
                row = {"hr": v.hr, "pulse": v.pulse, "resp": v.resp, "spo2": v.spo2}
                nulls += sum(1 for x in row.values() if x is None)
                negatives += sum(1 for x in row.values() if x < 0)
                above_100 += v.spo2 > 100
                rows.append(row)
            ws = [window_stats(rows[i:i + window]) for i in range(0, ticks - window + 1, window)]
            windows.extend(ws)
            first.append(ws[0])
    # Durées des périodes de régime : la dernière période de chaque série, tronquée par la fin, est exclue.
    extra = {"variation_share": regimes["variation"] / regimes["ticks"],
             "durations": {k: ({"n": len(v), "min": min(v), "mean": st.fmean(v), "max": max(v)} if v else None)
                           for k, v in regimes["durations"].items()},
             "nulls": nulls, "negatives": negatives, "spo2_above_100": above_100,
             "windows": len(windows), "patients": len(first)}
    return windows, first, extra


# ------------------------------------------------------------------ CLI

def apply_overrides(population: PopulationParams, overrides) -> PopulationParams:
    for item in overrides:
        key, _, raw = item.partition("=")
        values = tuple(float(x) for x in raw.split(","))
        value = values[0] if len(values) == 1 else values
        if "." in key:
            block, name = key.split(".", 1)
            sub = getattr(population, block)
            cast = type(getattr(sub, name))
            population = dataclasses.replace(population, **{block: dataclasses.replace(sub, **{name: cast(value)})})
        else:
            population = dataclasses.replace(population, **{key: value})
    return population


def flat(d, prefix=""):
    for k, v in d.items():
        if isinstance(v, dict):
            yield from flat(v, f"{prefix}{k}.")
        else:
            yield f"{prefix}{k}", v


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--numerics", type=Path, default=None, help="Numerics.csv (lecture seule) pour les cibles")
    ap.add_argument("--seeds", type=int, nargs="+", default=[11, 22, 33])
    ap.add_argument("--patients", type=int, default=50)
    ap.add_argument("--ticks", type=int, default=7 * 481)
    ap.add_argument("--window", type=int, default=481)
    ap.add_argument("--set", dest="overrides", action="append", default=[])
    ap.add_argument("--json", type=Path, default=None)
    args = ap.parse_args(argv)

    population = apply_overrides(DEFAULT_POPULATION, args.overrides)
    w, first, extra = synthetic_windows(population, args.seeds, args.patients, args.ticks, args.window)
    result = {"generator_version": GENERATOR_VERSION, "population": dataclasses.asdict(population),
              "synthetic": summarize(w, first), "synthetic_extra": extra}
    if args.numerics:
        nw, nfirst, nextra = numerics_windows(args.numerics)
        result["numerics"] = summarize(nw, nfirst)
        result["numerics_extra"] = nextra

    syn = dict(flat(result["synthetic"]))
    num = dict(flat(result["numerics"])) if "numerics" in result else {}
    print(f"{'statistique':40} {'Numerics':>10} {'Synthetic':>10}")
    for key, value in syn.items():
        ref = num.get(key)
        print(f"{key:40} {'' if ref is None else f'{ref:10.3f}':>10} {value:10.3f}")
    print(json.dumps(extra, ensure_ascii=False))
    if args.json:
        args.json.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
