"""Générateur Synthetic (J2.4.3-A) : identifiants, graines, profils, séries, reproductibilité, dynamique.

Le générateur n'est pas encore branché sur l'ordonnanceur (J2.4.3-B) : ces tests l'exercent seul, sans
fichier, sans horloge et sans publieur. Les tests statistiques utilisent des graines fixées : ils sont
déterministes, et leurs bandes de tolérance (reports/J2.4.3_CADRAGE.md, Q14) sont larges à dessein.
Calibration détaillée : reports/J2.4.3_A_CALIBRATION.md.
"""
from __future__ import annotations

import dataclasses
import hashlib
import inspect
import json
import math
import random
import statistics as st
import unittest
from unittest import mock

import simulator.synthetic as syn
from simulator.synthetic import (DEFAULT_POPULATION, DRAWS_PER_TICK, GENERATOR_VERSION, INIT_DRAWS, MAX_PATIENTS,
                                 REGIME_STABLE, REGIME_VARIATION, SEED_MAX, DriftParams, RegimeParams,
                                 SyntheticError, SyntheticGenerator, SyntheticProfile, SyntheticSeries,
                                 SyntheticVitals, derive_seed, draw_profile, identity_for, new_seed, portable_exp,
                                 standard_normal, validate_count, validate_k_s, validate_seed)

SEED = 42
# Valeurs de référence du générateur 1.0.0 (graine 42). Toute différence impose d'incrémenter
# GENERATOR_VERSION et de documenter la nouvelle calibration.
GOLDEN_DERIVED_PROFILE_SEED = 6711866324177628739          # derive_seed(42, 1, "profile")
GOLDEN_DERIVED_DYNAMICS_SEED = 13510453167502423090        # derive_seed(42, 1, "dynamics")
GOLDEN_FIRST_TICK = [("MON-501", 64, 63, 15, 100), ("MON-502", 112, 112, 21, 97), ("MON-503", 94, 97, 15, 99)]
GOLDEN_SHA256_10_TICKS = "17cfa6ddd719a2db515217599ade8db07b9deb64f33fd740f349baaaedb7e582"


def series_values(series: SyntheticSeries, ticks: int) -> list[tuple[int, int, int, int]]:
    return [dataclasses.astuple(series.next_vitals()) for _ in range(ticks)]


def ac1(values) -> float:
    m = st.fmean(values)
    den = sum((x - m) ** 2 for x in values)
    return sum((values[i] - m) * (values[i - 1] - m) for i in range(1, len(values))) / den


def quantile(values, p) -> float:
    v = sorted(values)
    k = (len(v) - 1) * p
    lo, hi = math.floor(k), math.ceil(k)
    return v[lo] + (v[hi] - v[lo]) * (k - lo)


def profile(**overrides) -> SyntheticProfile:
    """Profil imposé par le code (EX-SYN-14), à partir d'un profil neutre."""
    base = dict(hr_mean=80.0, pulse_offset=0.0, hr_sd=1.5, hr_phi=0.97, cardiac_common_share=0.3, pulse_phi=0.99,
                resp_mean=16.0, resp_sd=1.0, resp_phi=0.995, resp_cardiac_share=0.1, spo2_mean=97.0, spo2_sd=0.4,
                spo2_phi=0.99, regimes=RegimeParams(), drift=DriftParams(tau_s=900.0, hr=1.5, resp=0.5, spo2=0.3))
    base.update(overrides)
    return SyntheticProfile(**base)


# ------------------------------------------------------------------ identifiants et validation

class IdentityAndValidationTest(unittest.TestCase):
    def test_identities_follow_d94_and_p22(self):
        first, last = identity_for(1), identity_for(MAX_PATIENTS)
        self.assertEqual((first.k_s, first.patient_id, first.device_id, first.assignment_id, first.room_id),
                         (1, "Patient_1001", "MON-501", "ASG-S001", "ROOM-S001"))
        self.assertEqual((last.patient_id, last.device_id, last.assignment_id), ("Patient_1499", "MON-999", "ASG-S499"))
        devices = {identity_for(k).device_id for k in range(1, MAX_PATIENTS + 1)}
        self.assertEqual(len(devices), MAX_PATIENTS)
        self.assertFalse(devices & {f"MON-{n:03d}" for n in range(1, 54)})       # aucun appareil Replay

    def test_invalid_patient_index_rejected(self):
        for bad in (0, -1, MAX_PATIENTS + 1, True, 1.0, "1", None):
            with self.subTest(k_s=bad), self.assertRaises(SyntheticError):
                identity_for(bad)
            with self.subTest(k_s=bad), self.assertRaises(SyntheticError):
                SyntheticSeries(SEED, bad)

    def test_seed_range(self):
        self.assertEqual(validate_seed(0), 0)
        self.assertEqual(validate_seed(SEED_MAX), SEED_MAX)
        for bad in (-1, SEED_MAX + 1, True, 1.5, "42", None):
            with self.subTest(seed=bad), self.assertRaises(SyntheticError):
                validate_seed(bad)
            with self.subTest(seed=bad), self.assertRaises(SyntheticError):
                SyntheticGenerator(1, bad)

    def test_count_range(self):
        self.assertEqual(validate_count(1), 1)
        self.assertEqual(validate_count(MAX_PATIENTS), MAX_PATIENTS)
        for bad in (0, MAX_PATIENTS + 1, True, 2.0):
            with self.subTest(count=bad), self.assertRaises(SyntheticError):
                SyntheticGenerator(bad, SEED)

    def test_validate_k_s_and_error_type(self):
        self.assertEqual(validate_k_s(7), 7)
        self.assertTrue(issubclass(SyntheticError, ValueError))

    def test_new_seed_in_range(self):
        for _ in range(20):
            seed = new_seed()
            self.assertIsInstance(seed, int)
            self.assertTrue(0 <= seed <= SEED_MAX)


# ------------------------------------------------------------------ graines et tirages

class SeedDerivationTest(unittest.TestCase):
    def test_documented_formula(self):
        text = f"smart-hospital-synthetic/1/profile/{SEED}/1"
        expected = int.from_bytes(hashlib.sha256(text.encode("ascii")).digest()[:8], "big")
        self.assertEqual(derive_seed(SEED, 1, "profile"), expected)
        self.assertEqual(expected, GOLDEN_DERIVED_PROFILE_SEED)
        self.assertEqual(derive_seed(SEED, 1, "dynamics"), GOLDEN_DERIVED_DYNAMICS_SEED)

    def test_usages_patients_and_seeds_are_distinct(self):
        values = {derive_seed(seed, k, usage) for seed in (0, 1, SEED) for k in (1, 2, 499)
                  for usage in ("profile", "dynamics")}
        self.assertEqual(len(values), 3 * 3 * 2)
        self.assertTrue(all(0 <= v < 2**64 for v in values))

    def test_unknown_usage_rejected(self):
        for bad in ("", "Profile", "noise", None):
            with self.subTest(usage=bad), self.assertRaises(SyntheticError):
                derive_seed(SEED, 1, bad)


class PortableDrawsTest(unittest.TestCase):
    def test_standard_normal_uses_exactly_twelve_uniforms(self):
        rng, ref = random.Random(7), random.Random(7)
        value = standard_normal(rng)
        expected = sum(ref.random() for _ in range(12)) - 6.0
        self.assertEqual(rng.getstate(), ref.getstate())
        self.assertAlmostEqual(value, expected, places=12)

    def test_standard_normal_moments_and_bounds(self):
        rng = random.Random(2026)
        draws = [standard_normal(rng) for _ in range(20_000)]
        self.assertTrue(all(-6.0 <= x <= 6.0 for x in draws))
        self.assertLess(abs(st.fmean(draws)), 0.05)
        self.assertTrue(0.97 < st.pstdev(draws) < 1.03)

    def test_portable_exp_matches_math_exp(self):
        for i in range(-40, 41):
            x = i / 10
            self.assertAlmostEqual(portable_exp(x) / math.exp(x), 1.0, places=12, msg=x)
        for bad in (-4.01, 4.01, float("nan")):
            with self.subTest(x=bad), self.assertRaises(SyntheticError):
                portable_exp(bad)

    def test_no_gaussian_from_random_module(self):
        source = inspect.getsource(syn)
        self.assertNotIn(".gauss(", source)
        self.assertNotIn("normalvariate", source)
        self.assertNotIn("random.seed(", source)


# ------------------------------------------------------------------ profils

class ProfileTest(unittest.TestCase):
    def test_profile_is_deterministic(self):
        self.assertEqual(draw_profile(SEED, 3), draw_profile(SEED, 3))

    def test_profiles_are_individual(self):
        profiles = [draw_profile(SEED, k) for k in range(1, 51)]
        self.assertEqual(len({p.hr_mean for p in profiles}), 50)
        self.assertNotEqual(draw_profile(SEED, 3), draw_profile(SEED + 1, 3))

    def test_profiles_respect_population_bounds(self):
        pop = DEFAULT_POPULATION
        for k in range(1, 201):
            p = draw_profile(SEED, k)
            self.assertTrue(pop.hr_mean[2] <= p.hr_mean <= pop.hr_mean[3])
            self.assertTrue(abs(p.pulse_offset) <= pop.pulse_offset[3])
            self.assertTrue(pop.resp_mean[2] <= p.resp_mean <= pop.resp_mean[3])
            self.assertTrue(p.spo2_mean < pop.spo2_reference)
            self.assertTrue(p.hr_sd > 0 and p.resp_sd > 0 and p.spo2_sd > 0)

    def test_profile_population_spread(self):
        means = [draw_profile(SEED, k).hr_mean for k in range(1, 301)]
        self.assertTrue(85 < st.median(means) < 95)
        self.assertTrue(10 < st.pstdev(means) < 16)

    def test_profile_to_dict_is_json_serializable(self):
        d = draw_profile(SEED, 1).to_dict()
        self.assertEqual(set(d["regimes"]), {"stable_min_s", "stable_max_s", "variation_min_s", "variation_max_s",
                                            "variation_factor"})
        self.assertEqual(set(d["drift"]), {"tau_s", "hr", "resp", "spo2"})
        json.dumps(d, allow_nan=False)

    def test_invalid_profiles_rejected(self):
        cases = {
            "phi égal à 1": dict(hr_phi=1.0), "phi négatif": dict(resp_phi=-0.1), "écart type négatif": dict(hr_sd=-1.0),
            "moyenne NaN": dict(hr_mean=float("nan")), "moyenne infinie": dict(spo2_mean=float("inf")),
            "part > 1": dict(cardiac_common_share=1.5), "booléen": dict(hr_mean=True), "texte": dict(resp_mean="16"),
            "régimes de mauvais type": dict(regimes={}), "dérive de mauvais type": dict(drift=None),
        }
        for name, overrides in cases.items():
            with self.subTest(name), self.assertRaises(SyntheticError):
                profile(**overrides)

    def test_invalid_regime_and_drift_params_rejected(self):
        for kwargs in (dict(stable_min_s=0), dict(stable_min_s=500, stable_max_s=400), dict(variation_max_s=1.5),
                       dict(variation_min_s=10, variation_max_s=5), dict(variation_factor=0.5)):
            with self.subTest(kwargs), self.assertRaises(SyntheticError):
                RegimeParams(**kwargs)
        for kwargs in (dict(tau_s=0.5), dict(tau_s=float("inf")), dict(hr=-1.0), dict(spo2=float("nan"))):
            with self.subTest(kwargs), self.assertRaises(SyntheticError):
                DriftParams(**kwargs)


# ------------------------------------------------------------------ séries : génération et reproductibilité

class GenerationTest(unittest.TestCase):
    def test_four_integer_signals_within_technical_bounds(self):
        gen = SyntheticGenerator(100, SEED)
        for _ in range(300):
            for _identity, v in gen.step():
                for value in dataclasses.astuple(v):
                    self.assertIs(type(value), int)
                    self.assertGreaterEqual(value, 0)
                self.assertLessEqual(v.spo2, 100)

    def test_technical_bounds_hold_for_extreme_imposed_profile(self):
        series = SyntheticSeries(SEED, 1, profile(hr_mean=1.0, hr_sd=8.0, resp_mean=0.5, resp_sd=3.0,
                                                  spo2_mean=104.0, spo2_sd=3.0, pulse_offset=-3.0))
        values = series_values(series, 2000)
        self.assertTrue(all(min(row) >= 0 for row in values))
        self.assertTrue(all(row[3] <= 100 for row in values))
        self.assertIn(0, {row[0] for row in values})               # la borne technique a bien servi
        self.assertIn(100, {row[3] for row in values})

    def test_golden_values(self):
        gen = SyntheticGenerator(3, SEED)
        rows = [[ident.device_id, *dataclasses.astuple(v)] for _ in range(10) for ident, v in gen.step()]
        self.assertEqual([tuple(r) for r in rows[:3]], GOLDEN_FIRST_TICK)
        digest = hashlib.sha256(json.dumps(rows, separators=(",", ":")).encode()).hexdigest()
        self.assertEqual(digest, GOLDEN_SHA256_10_TICKS, f"generator_version {GENERATOR_VERSION} : valeurs modifiées")

    def test_same_seed_same_profiles_and_series(self):
        a, b = SyntheticGenerator(5, SEED), SyntheticGenerator(5, SEED)
        self.assertEqual(a.describe(), b.describe())
        self.assertEqual([a.step() for _ in range(600)], [b.step() for _ in range(600)])

    def test_different_seed_different_series(self):
        a = series_values(SyntheticSeries(SEED, 1), 300)
        b = series_values(SyntheticSeries(SEED + 1, 1), 300)
        self.assertNotEqual(a, b)

    def test_prefix_stability_when_count_grows(self):
        small, large = SyntheticGenerator(7, SEED), SyntheticGenerator(20, SEED)
        for _ in range(300):
            self.assertEqual(small.step(), large.step()[:7])

    def test_patient_series_independent_of_other_patients_and_order(self):
        alone = series_values(SyntheticSeries(SEED, 5), 400)
        gen = SyntheticGenerator(20, SEED)
        in_group = [dataclasses.astuple(gen.step()[4][1]) for _ in range(400)]
        self.assertEqual(alone, in_group)
        # Ordre d'avancement inversé : patients 20 à 1, un pas chacun.
        series = [SyntheticSeries(SEED, k) for k in range(20, 0, -1)]
        reversed_order = []
        for _ in range(400):
            row = [s.next_vitals() for s in series]
            reversed_order.append(dataclasses.astuple(row[15]))   # k_s = 5
        self.assertEqual(alone, reversed_order)

    def test_profile_and_dynamics_streams_are_independent(self):
        natural = SyntheticSeries(SEED, 4)
        imposed = SyntheticSeries(SEED, 4, profile=draw_profile(SEED, 9))
        for _ in range(50):
            natural.next_vitals()
            imposed.next_vitals()
        self.assertEqual(natural._rng.getstate(), imposed._rng.getstate())
        # Même profil, dynamique d'un autre patient : séries différentes.
        self.assertNotEqual(series_values(SyntheticSeries(SEED, 9), 200),
                            series_values(SyntheticSeries(SEED, 4, profile=draw_profile(SEED, 9)), 200))

    def test_constant_number_of_draws_per_tick(self):
        fast_switching = profile(regimes=RegimeParams(stable_min_s=1, stable_max_s=3, variation_min_s=1,
                                                      variation_max_s=2))
        series = SyntheticSeries(SEED, 2, fast_switching)
        reference = random.Random(derive_seed(SEED, 2, "dynamics"))
        for _ in range(INIT_DRAWS):
            reference.random()
        self.assertEqual(series._rng.getstate(), reference.getstate())
        regimes = set()
        for _ in range(300):
            regimes.add(series.regime)
            series.next_vitals()
            for _ in range(DRAWS_PER_TICK):
                reference.random()
            self.assertEqual(series._rng.getstate(), reference.getstate())
        self.assertEqual(regimes, {REGIME_STABLE, REGIME_VARIATION})
        self.assertEqual((INIT_DRAWS, DRAWS_PER_TICK), (98, 97))

    def test_repeated_initialisation_restarts_series(self):
        first = series_values(SyntheticSeries(SEED, 3), 100)
        again = SyntheticSeries(SEED, 3)
        self.assertEqual(series_values(again, 100), first)
        self.assertEqual(series_values(SyntheticSeries(SEED, 3), 100), first)      # aucune reprise (D106)
        self.assertNotEqual(series_values(again, 100), first)                       # suite de la même instance

    def test_tick_counter(self):
        gen = SyntheticGenerator(3, SEED)
        self.assertEqual(gen.tick, 0)
        for _ in range(5):
            gen.step()
        self.assertEqual(gen.tick, 5)
        self.assertTrue(all(s.tick == 5 for s in gen.series))

    def test_long_run(self):
        series = SyntheticSeries(SEED, 11)
        values = series_values(series, 5000)
        self.assertEqual(len(values), 5000)
        self.assertEqual(series.tick, 5000)
        self.assertGreater(len({row[0] for row in values}), 3)

    def test_independent_of_global_random_state(self):
        a = SyntheticSeries(SEED, 6)
        expected = series_values(SyntheticSeries(SEED, 6), 100)
        got = []
        for i in range(100):
            random.seed(i)
            random.random()
            got.append(dataclasses.astuple(a.next_vitals()))
        self.assertEqual(got, expected)

    def test_no_file_access(self):
        with mock.patch("builtins.open", side_effect=AssertionError("lecture de fichier")), \
                mock.patch("pathlib.Path.open", side_effect=AssertionError("lecture de fichier")), \
                mock.patch("pathlib.Path.read_text", side_effect=AssertionError("lecture de fichier")):
            gen = SyntheticGenerator(10, SEED)
            for _ in range(20):
                gen.step()


class GeneratorTest(unittest.TestCase):
    def test_step_order_and_identities(self):
        gen = SyntheticGenerator(4, SEED)
        row = gen.step()
        self.assertEqual([ident.device_id for ident, _ in row], ["MON-501", "MON-502", "MON-503", "MON-504"])
        self.assertTrue(all(isinstance(v, SyntheticVitals) for _, v in row))

    def test_describe(self):
        gen = SyntheticGenerator(3, SEED)
        d = gen.describe()
        self.assertEqual((d["generator"], d["generator_version"], d["seed"], d["patients_count"]),
                         ("smart-hospital-synthetic", "1.0.0", SEED, 3))
        self.assertIn("non cliniques", d["data_notice"])
        self.assertEqual([p["patient_id"] for p in d["patients"]], ["Patient_1001", "Patient_1002", "Patient_1003"])
        self.assertEqual(d["patients"][1]["profile"], draw_profile(SEED, 2).to_dict())
        json.dumps(d, allow_nan=False)

    def test_imposed_profiles(self):
        imposed = profile(hr_mean=140.0)
        gen = SyntheticGenerator(3, SEED, profiles={2: imposed})
        self.assertIs(gen.series[1].profile, imposed)
        self.assertEqual(gen.series[0].profile, draw_profile(SEED, 1))
        for bad in ({4: imposed}, {0: imposed}, {"2": imposed}):
            with self.subTest(bad), self.assertRaises(SyntheticError):
                SyntheticGenerator(3, SEED, profiles=bad)
        with self.assertRaises(SyntheticError):
            SyntheticSeries(SEED, 1, profile={"hr_mean": 80})


# ------------------------------------------------------------------ dynamique (statistiques déterministes)

class DynamicsTest(unittest.TestCase):
    """40 patients, graine 2026, trois fenêtres de 481 ticks chacun (comparables à Numerics.csv)."""

    PATIENTS, WINDOW, WINDOWS = 40, 481, 3

    @classmethod
    def setUpClass(cls):
        gen = SyntheticGenerator(cls.PATIENTS, 2026)
        ticks = cls.WINDOW * cls.WINDOWS
        rows = [gen.step() for _ in range(ticks)]
        cls.series = {k: [dataclasses.astuple(rows[t][k][1]) for t in range(ticks)] for k in range(cls.PATIENTS)}
        cls.windows = [cls.series[k][i * cls.WINDOW:(i + 1) * cls.WINDOW]
                       for k in range(cls.PATIENTS) for i in range(cls.WINDOWS)]

    def column(self, window, j):
        return [row[j] for row in window]

    def test_ar1_persistence_and_not_independent_draws(self):
        acs = [ac1(self.column(w, 0)) for w in self.windows]
        self.assertTrue(0.85 <= st.median(acs) <= 0.98, st.median(acs))
        shuffler = random.Random(0)
        shuffled = []
        for w in self.windows:
            hr = self.column(w, 0)
            shuffler.shuffle(hr)
            shuffled.append(ac1(hr))
        self.assertLess(abs(st.median(shuffled)), 0.1)

    def test_temporal_variability(self):
        sds = [st.pstdev(self.column(w, 0)) for w in self.windows]
        self.assertTrue(1.0 <= st.median(sds) <= 2.5, st.median(sds))
        self.assertTrue(all(st.pstdev([row[0] for row in s]) > 0 for s in self.series.values()))
        steps = [abs(w[i][0] - w[i - 1][0]) for w in self.windows for i in range(1, len(w))]
        self.assertLessEqual(quantile(steps, 0.99), 6)
        unchanged = sum(1 for s in steps if s == 0) / len(steps)
        self.assertTrue(0.5 <= unchanged <= 0.9, unchanged)

    def test_hr_pulse_coherence(self):
        firsts = [self.series[k][:self.WINDOW] for k in range(self.PATIENTS)]
        hr_means = [st.fmean(self.column(w, 0)) for w in firsts]
        pulse_means = [st.fmean(self.column(w, 1)) for w in firsts]
        self.assertGreaterEqual(st.correlation(hr_means, pulse_means), 0.95)
        self.assertLessEqual(quantile([abs(a - b) for a, b in zip(hr_means, pulse_means)], 0.9), 3.0)
        intra = [st.correlation(self.column(w, 0), self.column(w, 1)) for w in self.windows]
        self.assertTrue(0.2 <= st.median(intra) <= 0.8, st.median(intra))

    def test_weak_hr_resp_coupling_and_no_hr_spo2_dependence(self):
        hr_resp = [st.correlation(self.column(w, 0), self.column(w, 2)) for w in self.windows]
        self.assertTrue(0.0 <= st.median(hr_resp) <= 0.4, st.median(hr_resp))
        hr_spo2 = [st.correlation(self.column(w, 0), self.column(w, 3)) for w in self.windows
                   if st.pstdev(self.column(w, 3)) > 0]
        self.assertLess(abs(st.median(hr_spo2)), 0.15)

    def test_spo2_near_ceiling(self):
        spo2 = [row[3] for s in self.series.values() for row in s]
        at_100 = sum(1 for x in spo2 if x == 100) / len(spo2)
        ge_95 = sum(1 for x in spo2 if x >= 95) / len(spo2)
        self.assertTrue(0.10 <= at_100 <= 0.40, at_100)
        self.assertTrue(0.60 <= ge_95 <= 0.95, ge_95)
        self.assertLessEqual(max(spo2), 100)

    def test_regime_durations_and_share(self):
        series = SyntheticSeries(2026, 1)
        durations = {REGIME_STABLE: [], REGIME_VARIATION: []}
        current, run, variation_ticks, ticks = series.regime, 0, 0, 30_000
        for _ in range(ticks):
            regime = series.regime
            if regime != current:
                durations[current].append(run)
                current, run = regime, 0
            run += 1
            variation_ticks += regime == REGIME_VARIATION
            series.next_vitals()
        reg = DEFAULT_POPULATION.regimes
        stable, variation = durations[REGIME_STABLE][1:], durations[REGIME_VARIATION][1:]   # hors période initiale
        self.assertTrue(stable and variation)
        self.assertTrue(all(reg.stable_min_s <= d <= reg.stable_max_s for d in stable), stable)
        self.assertTrue(all(reg.variation_min_s <= d <= reg.variation_max_s for d in variation), variation)
        self.assertTrue(0.1 <= variation_ticks / ticks <= 0.3)

    def test_variation_regime_amplifies_fast_components(self):
        p = profile(hr_sd=5.0, drift=DriftParams(hr=0.0, resp=0.0, spo2=0.0))
        series = SyntheticSeries(2026, 2, p)
        steps = {REGIME_STABLE: [], REGIME_VARIATION: []}
        previous = None
        for _ in range(40_000):
            regime = series.regime
            hr = series.next_vitals().hr
            if previous is not None:
                steps[regime].append(hr - previous)
            previous = hr
        ratio = st.pstdev(steps[REGIME_VARIATION]) / st.pstdev(steps[REGIME_STABLE])
        self.assertTrue(1.5 <= ratio <= 2.5, ratio)        # facteur de conception : 2

    def test_slow_drift_alone(self):
        p = profile(hr_sd=0.0, resp_sd=0.0, spo2_sd=0.0, spo2_mean=95.0,
                    drift=DriftParams(tau_s=900.0, hr=3.0, resp=1.0, spo2=0.5))
        series = SyntheticSeries(2026, 3, p)
        values = series_values(series, 3600)
        hr = [row[0] for row in values]
        self.assertGreater(st.pstdev(hr), 0.5)                                      # la dérive varie
        self.assertLessEqual(max(abs(hr[i] - hr[i - 1]) for i in range(1, len(hr))), 1)   # lentement
        self.assertGreater(ac1(hr), 0.99)
        self.assertEqual([row[1] for row in values], hr)                            # PULSE suit HR (δ = 0)
        d_hr, d_resp, d_spo2 = series.drift
        self.assertTrue(all(math.isfinite(x) for x in (d_hr, d_resp, d_spo2)))

    def test_constant_profile_without_noise_or_drift(self):
        p = profile(hr_mean=72.4, pulse_offset=1.2, hr_sd=0.0, resp_mean=14.6, resp_sd=0.0, spo2_mean=100.7,
                    spo2_sd=0.0, drift=DriftParams(hr=0.0, resp=0.0, spo2=0.0))
        values = set(series_values(SyntheticSeries(SEED, 1, p), 500))
        self.assertEqual(values, {(72, 74, 15, 100)})

    def test_imposed_profile_is_followed(self):
        p = profile(hr_mean=140.0, resp_mean=30.0, spo2_mean=90.0)
        values = series_values(SyntheticSeries(2026, 4, p), 3600)
        self.assertTrue(136 <= st.fmean(row[0] for row in values) <= 144)
        self.assertTrue(28 <= st.fmean(row[2] for row in values) <= 32)
        self.assertTrue(88 <= st.fmean(row[3] for row in values) <= 92)


if __name__ == "__main__":
    unittest.main()
