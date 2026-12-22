"""Générateur Synthetic (J2.4.3-A) : séries de signes vitaux SYNTHÉTIQUES, déterministes, à 1 Hz.

AVERTISSEMENT : ces séries sont des données de SIMULATION LOGICIELLE. Leurs paramètres sont calibrés
sur des statistiques descriptives de Numerics.csv (53 patients, 481 s chacun) ou fixés comme valeurs de
conception. Ce ne sont ni des normes physiologiques, ni des seuils cliniques, ni des mesures réelles.

Ce module est autonome : il ne lit aucun fichier (ni data/raw, ni référentiel), ne connaît ni l'horloge,
ni la vitesse, ni run_id, ni le publieur. Depuis J2.4.3-B, il est intégré à l'ordonnanceur commun :
ReplayRunner(synthetic=SyntheticGenerator(...)) enveloppe chaque SyntheticSeries dans un
simulator.replay.SyntheticStream, qui l'avance d'un pas par tick (D121).

Interface publique :
    SyntheticSeries(seed, k_s, profile=None)   un patient ; next_vitals() avance d'UN tick
    SyntheticGenerator(count, seed, profiles)   K patients (k_s = 1..K) ; step() avance d'un tick
    draw_profile(seed, k_s)                     profil individuel tiré de la graine
    identity_for(k_s)                           identifiants du patient synthétique k_s
    derive_seed(seed, k_s, usage)               graine dérivée (usages "profile" et "dynamics")
    new_seed()                                  graine tirée par le module secrets (à enregistrer)

Modèle (rapport reports/J2.4.3_A_CALIBRATION.md, § 3) : pour chaque patient, un profil tiré une fois,
puis à chaque tick :
    c  composante cardiaque commune à HR et PULSE, AR(1)
    h, p  composantes propres à HR et à PULSE, AR(1)
    r  composante propre à RESP, AR(1) ; RESP reçoit aussi une faible part de c
    s  composante de SpO2, AR(1) lent, sans lien avec HR
    D  dérives lentes (Ornstein-Uhlenbeck discrétisé) de HR (suivie par PULSE), RESP et SpO2
    régimes « stable » et « variation » (durées minimales) : en variation, les innovations des
    composantes rapides sont multipliées par variation_factor
    HR = μ_HR + D_HR + c + h      PULSE = μ_HR + δ + D_HR + c + p
    RESP = μ_R + D_R + √w_R·σ_R·(c/σ_c) + r      SpO2 = min(100, μ_S + D_S + s)
Les sorties sont arrondies à l'entier (round), jamais négatives, SpO2 ≤ 100 ; aucune valeur null.

Reproductibilité : chaque patient possède deux générateurs random.Random indépendants, dérivés de
(graine, k_s) par SHA-256 : "profile" (profil) et "dynamics" (séries). La série d'un patient ne dépend
donc ni de K, ni des autres patients, ni de l'ordre d'appel. Les tirages gaussiens sont des sommes de
12 uniformes moins 6 (Irwin-Hall) : seule la suite de random() est utilisée, dont Python garantit la
stabilité. Le nombre de tirages est constant : INIT_DRAWS à l'initialisation, DRAWS_PER_TICK par tick,
quel que soit le régime. Promesse documentée : mêmes séries pour une même version du générateur, une
même graine, un même k_s, un même profil, sur une même version mineure de Python.
"""
from __future__ import annotations

import hashlib
import math
import random
import secrets
from dataclasses import asdict, dataclass, field, fields
from typing import Mapping

from simulator.contract import SYNTHETIC_GENERATOR

GENERATOR_NAME = SYNTHETIC_GENERATOR          # "smart-hospital-synthetic" (contrat 2.0.0, § 8.2)
GENERATOR_VERSION = "1.0.0"                   # indépendante de SIMULATOR_VERSION (Q10)
DATA_NOTICE = "données de simulation logicielle, non cliniques"

SEED_MAX = 2**53 - 1                          # exact dans tout analyseur JSON (Q9)
MAX_PATIENTS = 499                            # MON-501 à MON-999 (D94)
DEVICE_OFFSET = 500
PATIENT_OFFSET = 1000

DERIVATION_SCHEME = 1                         # version du schéma de dérivation des graines
USAGE_PROFILE = "profile"
USAGE_DYNAMICS = "dynamics"
USAGES = (USAGE_PROFILE, USAGE_DYNAMICS)

UNIFORMS_PER_NORMAL = 12
NORMALS_PER_TICK = 8                          # c, h, p, r, s, D_HR, D_R, D_S
DRAWS_PER_TICK = NORMALS_PER_TICK * UNIFORMS_PER_NORMAL + 1      # + 1 uniforme de régime = 97
INIT_DRAWS = NORMALS_PER_TICK * UNIFORMS_PER_NORMAL + 2          # + régime initial et sa durée = 98

REGIME_STABLE = "stable"
REGIME_VARIATION = "variation"

SPO2_CEILING = 100
_MAX_REJECTIONS = 1000


class SyntheticError(ValueError):
    """Paramètre, graine ou identifiant invalide : rien n'est généré (code 2 lors de l'intégration)."""


# ---------------------------------------------------------------- validation et identifiants

def _is_int(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def validate_seed(seed) -> int:
    if not _is_int(seed) or not 0 <= seed <= SEED_MAX:
        raise SyntheticError(f"graine invalide : {seed!r} (entier de 0 à 2^53 - 1 attendu)")
    return seed


def validate_k_s(k_s) -> int:
    if not _is_int(k_s) or not 1 <= k_s <= MAX_PATIENTS:
        raise SyntheticError(f"indice de patient synthétique invalide : {k_s!r} (entier de 1 à {MAX_PATIENTS})")
    return k_s


def validate_count(count) -> int:
    if not _is_int(count) or not 1 <= count <= MAX_PATIENTS:
        raise SyntheticError(f"nombre de patients synthétiques invalide : {count!r} (entier de 1 à {MAX_PATIENTS})")
    return count


def new_seed() -> int:
    """Graine tirée par le module secrets, quand l'utilisateur n'en fournit pas ; elle doit être enregistrée."""
    return secrets.randbelow(SEED_MAX + 1)


@dataclass(frozen=True)
class SyntheticIdentity:
    """Identifiants du patient synthétique k_s (D94, P22). Aucune collision possible avec MON-001..MON-053."""
    k_s: int
    patient_id: str
    device_id: str
    assignment_id: str
    room_id: str

    def to_dict(self) -> dict:
        return asdict(self)


def identity_for(k_s) -> SyntheticIdentity:
    k_s = validate_k_s(k_s)
    return SyntheticIdentity(k_s, f"Patient_{PATIENT_OFFSET + k_s}", f"MON-{DEVICE_OFFSET + k_s:03d}",
                             f"ASG-S{k_s:03d}", f"ROOM-S{k_s:03d}")


# ---------------------------------------------------------------- tirages portables

def derive_seed(seed, k_s, usage: str) -> int:
    """Graine dérivée : 8 premiers octets (entier non signé, gros-boutiste) du SHA-256 de la chaîne ASCII
    « smart-hospital-synthetic/1/{usage}/{graine}/{k_s} »."""
    seed = validate_seed(seed)
    k_s = validate_k_s(k_s)
    if usage not in USAGES:
        raise SyntheticError(f"usage de graine inconnu : {usage!r} (attendu : {', '.join(USAGES)})")
    text = f"{GENERATOR_NAME}/{DERIVATION_SCHEME}/{usage}/{seed}/{k_s}"
    return int.from_bytes(hashlib.sha256(text.encode("ascii")).digest()[:8], "big")


def standard_normal(rng: random.Random) -> float:
    """Loi normale centrée réduite approchée (Irwin-Hall) : somme de 12 uniformes moins 6.

    Seules des additions de valeurs de random() sont utilisées (opérations IEEE 754 exactes, ordre fixe) :
    le résultat ne dépend ni de la bibliothèque mathématique, ni de la plateforme. Valeurs dans [-6, 6]."""
    r = rng.random
    return (r() + r() + r() + r() + r() + r() + r() + r() + r() + r() + r() + r()) - 6.0


def portable_exp(x: float) -> float:
    """exp(x) par série de Taylor à nombre de termes fixe (additions, multiplications, divisions IEEE),
    pour |x| <= 4 : indépendant de la bibliothèque mathématique (utilisé seulement pour les profils)."""
    if not -4.0 <= x <= 4.0:
        raise SyntheticError(f"portable_exp : argument hors de [-4, 4] : {x!r}")
    a = abs(x)
    term = total = 1.0
    for n in range(1, 41):
        term = term * a / n
        total += term
    return total if x >= 0 else 1.0 / total


def _truncated_normal(rng: random.Random, mean: float, sd: float, lo: float, hi: float) -> float:
    for _ in range(_MAX_REJECTIONS):
        value = mean + sd * standard_normal(rng)
        if lo <= value <= hi:
            return value
    raise SyntheticError(f"loi normale tronquée impossible à tirer : ({mean}, {sd}) dans [{lo}, {hi}]")


def _lognormal(rng: random.Random, median: float, shape: float, z_bound: float) -> float:
    return median * portable_exp(shape * _truncated_normal(rng, 0.0, 1.0, -z_bound, z_bound))


# ---------------------------------------------------------------- paramètres

def _require(condition: bool, message: str) -> None:
    if not condition:
        raise SyntheticError(message)


def _finite(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


@dataclass(frozen=True)
class RegimeParams:
    """Régimes « stable » et « variation » : VALEURS DE CONCEPTION (non mesurables sur 481 s)."""
    stable_min_s: int = 300
    stable_max_s: int = 1200
    variation_min_s: int = 60
    variation_max_s: int = 300
    variation_factor: float = 2.0      # multiplicateur des innovations rapides en variation

    def __post_init__(self):
        for name in ("stable_min_s", "stable_max_s", "variation_min_s", "variation_max_s"):
            _require(_is_int(getattr(self, name)) and getattr(self, name) >= 1, f"{name} doit être un entier >= 1")
        _require(self.stable_min_s <= self.stable_max_s, "stable_min_s doit être <= stable_max_s")
        _require(self.variation_min_s <= self.variation_max_s, "variation_min_s doit être <= variation_max_s")
        _require(_finite(self.variation_factor) and self.variation_factor >= 1.0, "variation_factor doit être >= 1")

    @property
    def variation_share(self) -> float:
        """Part du temps en variation attendue (durées moyennes) ; sert au tirage du régime initial."""
        stable = (self.stable_min_s + self.stable_max_s) / 2
        variation = (self.variation_min_s + self.variation_max_s) / 2
        return variation / (stable + variation)


@dataclass(frozen=True)
class DriftParams:
    """Dérive lente Ornstein-Uhlenbeck : VALEURS DE CONCEPTION. Amplitudes = écarts types stationnaires."""
    tau_s: float = 900.0
    hr: float = 3.0                    # PULSE suit la dérive de HR
    resp: float = 1.0
    spo2: float = 0.5

    def __post_init__(self):
        _require(_finite(self.tau_s) and self.tau_s >= 1.0, "tau_s doit être un nombre fini >= 1")
        for name in ("hr", "resp", "spo2"):
            _require(_finite(getattr(self, name)) and getattr(self, name) >= 0, f"dérive {name} doit être >= 0")


@dataclass(frozen=True)
class SyntheticProfile:
    """Profil individuel d'un patient. Peut être construit directement par le code (EX-SYN-14).

    Les écarts types (*_sd) sont ceux des composantes rapides en régime stable ; hr_sd regroupe la
    composante commune (part cardiac_common_share de la variance) et la composante propre de HR ;
    PULSE reçoit une composante propre de même écart type que celle de HR."""
    hr_mean: float
    pulse_offset: float
    hr_sd: float
    hr_phi: float
    cardiac_common_share: float
    pulse_phi: float
    resp_mean: float
    resp_sd: float
    resp_phi: float
    resp_cardiac_share: float
    spo2_mean: float
    spo2_sd: float
    spo2_phi: float
    regimes: RegimeParams = field(default_factory=RegimeParams)
    drift: DriftParams = field(default_factory=DriftParams)

    def __post_init__(self):
        for f in fields(self):
            value = getattr(self, f.name)
            if f.name in ("regimes", "drift"):
                expected = RegimeParams if f.name == "regimes" else DriftParams
                _require(isinstance(value, expected), f"{f.name} doit être un {expected.__name__}")
                continue
            _require(_finite(value), f"{f.name} doit être un nombre fini : {value!r}")
            if f.name.endswith("_sd"):
                _require(value >= 0, f"{f.name} doit être >= 0")
            elif f.name.endswith("_phi"):
                _require(0 <= value < 1, f"{f.name} doit être dans [0, 1)")
            elif f.name.endswith("_share"):
                _require(0 <= value <= 1, f"{f.name} doit être dans [0, 1]")

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass(frozen=True)
class PopulationParams:
    """Lois de tirage des profils, figées pour generator_version 1.0.0 (calibration :
    reports/J2.4.3_A_CALIBRATION.md, § 5). Entre crochets : valeur initiale du cadrage, si elle diffère.
    Les régimes et la dérive sont des VALEURS DE CONCEPTION, non calibrées."""
    hr_mean: tuple = (90.0, 16.0, 60.0, 125.0)       # normale (moyenne, écart type) tronquée [écart type 13]
    pulse_offset: tuple = (0.0, 0.8, -6.0, 6.0)       # δ = μ PULSE − μ HR, normale tronquée
    hr_sd: tuple = (1.25, 0.85)                       # log-normale (médiane, paramètre) [(1,5 ; 0,75)]
    hr_phi: float = 0.97
    cardiac_common_share: float = 0.28               # part de la variance rapide de HR commune avec PULSE
    pulse_phi: float = 0.99                           # [0,97]
    resp_mean: tuple = (18.0, 3.0, 10.0, 26.0)        # [écart type 2,5]
    resp_sd: tuple = (1.15, 0.6)                      # [médiane 1,0]
    resp_phi: float = 0.995                           # [0,985]
    resp_cardiac_share: float = 0.1                   # [0,2]
    spo2_deficit: tuple = (3.6, 0.75)                 # μ SpO2 = spo2_reference − log-normale (médiane, paramètre)
    spo2_reference: float = 101.5
    spo2_sd: tuple = (0.4, 0.45)                      # [médiane 0,5]
    spo2_phi: float = 0.99                            # [0,95]
    lognormal_z_bound: float = 2.5                    # troncature des log-normales (en écarts types)
    regimes: RegimeParams = field(default_factory=RegimeParams)
    drift: DriftParams = field(default_factory=lambda: DriftParams(tau_s=900.0, hr=1.5, resp=0.5, spo2=0.3))
    # [dérive initiale : HR 3, RESP 1, SpO2 0,5]


DEFAULT_POPULATION = PopulationParams()


def draw_profile(seed, k_s, population: PopulationParams = DEFAULT_POPULATION) -> SyntheticProfile:
    """Profil du patient k_s, tiré du générateur dérivé (graine, k_s, "profile"), dans un ordre fixe."""
    rng = random.Random(derive_seed(seed, k_s, USAGE_PROFILE))
    pop = population
    zb = pop.lognormal_z_bound
    hr_mean = _truncated_normal(rng, *pop.hr_mean)
    pulse_offset = _truncated_normal(rng, *pop.pulse_offset)
    hr_sd = _lognormal(rng, *pop.hr_sd, zb)
    resp_mean = _truncated_normal(rng, *pop.resp_mean)
    resp_sd = _lognormal(rng, *pop.resp_sd, zb)
    spo2_mean = pop.spo2_reference - _lognormal(rng, *pop.spo2_deficit, zb)
    spo2_sd = _lognormal(rng, *pop.spo2_sd, zb)
    return SyntheticProfile(
        hr_mean=hr_mean, pulse_offset=pulse_offset, hr_sd=hr_sd, hr_phi=pop.hr_phi,
        cardiac_common_share=pop.cardiac_common_share, pulse_phi=pop.pulse_phi,
        resp_mean=resp_mean, resp_sd=resp_sd, resp_phi=pop.resp_phi, resp_cardiac_share=pop.resp_cardiac_share,
        spo2_mean=spo2_mean, spo2_sd=spo2_sd, spo2_phi=pop.spo2_phi,
        regimes=pop.regimes, drift=pop.drift)


# ---------------------------------------------------------------- séries

@dataclass(frozen=True)
class SyntheticVitals:
    """Un échantillon : quatre mesures entières (mêmes noms que SourceSample, P30)."""
    hr: int
    pulse: int
    resp: int
    spo2: int


def _duration(u: float, lo: int, hi: int) -> int:
    return min(hi, lo + int(u * (hi - lo + 1)))


class SyntheticSeries:
    """Série d'un patient synthétique. Chaque appel à next_vitals() correspond à UN tick (1 s simulée).

    Deux instances de même (graine, k_s, profil) produisent la même suite ; une nouvelle instance
    recommence la série depuis le début (aucune reprise, D106)."""

    def __init__(self, seed, k_s, profile: SyntheticProfile | None = None,
                 population: PopulationParams = DEFAULT_POPULATION):
        self.seed = validate_seed(seed)
        self.identity = identity_for(k_s)
        if profile is None:
            profile = draw_profile(seed, k_s, population)
        if not isinstance(profile, SyntheticProfile):
            raise SyntheticError(f"profil invalide : {profile!r}")
        self.profile = p = profile
        self._rng = random.Random(derive_seed(seed, k_s, USAGE_DYNAMICS))

        # Écarts types stationnaires (régime stable) et coefficients d'innovation.
        self._sd_c = p.hr_sd * math.sqrt(p.cardiac_common_share)
        self._sd_h = p.hr_sd * math.sqrt(1.0 - p.cardiac_common_share)
        self._sd_r = p.resp_sd * math.sqrt(1.0 - p.resp_cardiac_share)
        self._resp_coupling = (p.resp_sd * math.sqrt(p.resp_cardiac_share) / self._sd_c) if self._sd_c > 0 else 0.0
        self._k_hr = math.sqrt(1.0 - p.hr_phi ** 2)
        self._k_pulse = math.sqrt(1.0 - p.pulse_phi ** 2)
        self._k_resp = math.sqrt(1.0 - p.resp_phi ** 2)
        self._k_spo2 = math.sqrt(1.0 - p.spo2_phi ** 2)
        self._a_drift = 1.0 - 1.0 / p.drift.tau_s            # OU discrétisé à 1 s ; variance stationnaire = amplitude²
        self._k_drift = math.sqrt(1.0 - self._a_drift ** 2)

        # Initialisation (INIT_DRAWS tirages, ordre fixe) : états tirés dans leur loi stationnaire.
        rng = self._rng
        self._c = self._sd_c * standard_normal(rng)
        self._h = self._sd_h * standard_normal(rng)
        self._p = self._sd_h * standard_normal(rng)
        self._r = self._sd_r * standard_normal(rng)
        self._s = p.spo2_sd * standard_normal(rng)
        self._d_hr = p.drift.hr * standard_normal(rng)
        self._d_resp = p.drift.resp * standard_normal(rng)
        self._d_spo2 = p.drift.spo2 * standard_normal(rng)
        reg = p.regimes
        u_regime, u_duration = rng.random(), rng.random()
        self._regime = REGIME_VARIATION if u_regime < reg.variation_share else REGIME_STABLE
        self._remaining = self._draw_duration(u_duration)
        self._tick = 0

    def _draw_duration(self, u: float) -> int:
        reg = self.profile.regimes
        if self._regime == REGIME_STABLE:
            return _duration(u, reg.stable_min_s, reg.stable_max_s)
        return _duration(u, reg.variation_min_s, reg.variation_max_s)

    @property
    def tick(self) -> int:
        """Nombre de ticks déjà générés (= tick du prochain échantillon)."""
        return self._tick

    @property
    def regime(self) -> str:
        """Régime appliqué au prochain échantillon."""
        return self._regime

    @property
    def drift(self) -> tuple[float, float, float]:
        """Dérives courantes (HR, RESP, SpO2), après le dernier échantillon (diagnostic et tests)."""
        return self._d_hr, self._d_resp, self._d_spo2

    def next_vitals(self) -> SyntheticVitals:
        rng, p = self._rng, self.profile
        # DRAWS_PER_TICK tirages, toujours dans cet ordre, quel que soit le régime.
        z_c, z_h, z_p, z_r, z_s = (standard_normal(rng), standard_normal(rng), standard_normal(rng),
                                   standard_normal(rng), standard_normal(rng))
        z_dh, z_dr, z_ds = standard_normal(rng), standard_normal(rng), standard_normal(rng)
        u_regime = rng.random()

        f = p.regimes.variation_factor if self._regime == REGIME_VARIATION else 1.0
        self._c = p.hr_phi * self._c + f * self._sd_c * self._k_hr * z_c
        self._h = p.hr_phi * self._h + f * self._sd_h * self._k_hr * z_h
        self._p = p.pulse_phi * self._p + f * self._sd_h * self._k_pulse * z_p
        self._r = p.resp_phi * self._r + f * self._sd_r * self._k_resp * z_r
        self._s = p.spo2_phi * self._s + f * p.spo2_sd * self._k_spo2 * z_s
        a, k = self._a_drift, self._k_drift
        self._d_hr = a * self._d_hr + p.drift.hr * k * z_dh
        self._d_resp = a * self._d_resp + p.drift.resp * k * z_dr
        self._d_spo2 = a * self._d_spo2 + p.drift.spo2 * k * z_ds

        cardiac = p.hr_mean + self._d_hr + self._c
        hr = cardiac + self._h
        pulse = cardiac + p.pulse_offset + self._p
        resp = p.resp_mean + self._d_resp + self._resp_coupling * self._c + self._r
        spo2 = p.spo2_mean + self._d_spo2 + self._s
        vitals = SyntheticVitals(hr=max(0, round(hr)), pulse=max(0, round(pulse)), resp=max(0, round(resp)),
                                 spo2=min(SPO2_CEILING, max(0, round(spo2))))

        self._tick += 1
        self._remaining -= 1
        if self._remaining == 0:
            self._regime = REGIME_STABLE if self._regime == REGIME_VARIATION else REGIME_VARIATION
            self._remaining = self._draw_duration(u_regime)
        return vitals


class SyntheticGenerator:
    """K patients synthétiques (k_s = 1..K), avancés ensemble, un tick par appel à step()."""

    def __init__(self, count, seed, *, profiles: Mapping[int, SyntheticProfile] | None = None,
                 population: PopulationParams = DEFAULT_POPULATION):
        count = validate_count(count)
        self.seed = validate_seed(seed)
        profiles = dict(profiles or {})
        unknown = sorted(k for k in profiles if not (_is_int(k) and 1 <= k <= count))
        if unknown:
            raise SyntheticError(f"profils imposés pour des patients absents : {unknown}")
        self.series = tuple(SyntheticSeries(seed, k_s, profiles.get(k_s), population) for k_s in range(1, count + 1))

    @property
    def count(self) -> int:
        return len(self.series)

    @property
    def tick(self) -> int:
        return self.series[0].tick

    def step(self) -> tuple[tuple[SyntheticIdentity, SyntheticVitals], ...]:
        """Un échantillon par patient pour le tick courant, dans l'ordre des k_s."""
        return tuple((s.identity, s.next_vitals()) for s in self.series)

    def describe(self) -> dict:
        """Description reproductible : générateur, version, graine, nombre de patients, avertissement,
        identités et profils. simulator.replay.describe_synthetic la complète (seed_origin, seed_derivation,
        python_version, population, profile_source) pour former le bloc « synthetic » du manifeste (D123)."""
        return {
            "generator": GENERATOR_NAME,
            "generator_version": GENERATOR_VERSION,
            "seed": self.seed,
            "patients_count": self.count,
            "data_notice": DATA_NOTICE,
            "patients": [{**s.identity.to_dict(), "profile": s.profile.to_dict()} for s in self.series],
        }
