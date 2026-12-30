"""Shared code for the trials of the third draft (r2_*.py), written to answer the second independent review.

Unlike rev_core.py, this file is self-contained and can be run again later:
- the stock tables are rebuilt from the DATA ROOT (default /home/user/microgrid-data, or the environment variable
  MICROGRID_DATA_ROOT) with microgrid.stock.build_stock_table, and cached as parquet in a cache folder
  (S2_TRIAL_CACHE, default the system's temporary folder). Deleting the cache only costs time;
- the weights and the average distances behind the blank costs are written out below (the values of lmg.pkl and
  blank.pkl of the first trials, six decimals), so no scratch file is needed.
Run from the repository root:  uv run python docs/validation/s2-design-trials/r2_<name>.py
Distances, candidates and sizing are exactly those of rev_core.py (the rule stated in section 5.1 of the design).
"""
import os, tempfile, warnings
from pathlib import Path
import numpy as np, pandas as pd
warnings.filterwarnings("ignore")

ROOT = Path(os.environ.get("MICROGRID_DATA_ROOT", "/home/user/microgrid-data"))
CACHE = Path(os.environ.get("S2_TRIAL_CACHE", Path(tempfile.gettempdir()) / "s2-design-trials-cache")); CACHE.mkdir(parents=True, exist_ok=True)
REL = {"resstock": "2025_release_1", "comstock": "2025_release_3"}
E = "annual_energy.electricity.total"; G = "annual_energy.natural_gas.total"; A = "annual_energy.all_fuels.total"
S5 = ["DC", "MD", "PA", "VA", "OH"]
NUM = ("floor_area", "stories", "dwelling_units")
VORD = ["before_1960", "1960s", "1970s", "1980s", "1990s", "2000_or_later"]
PLACES = {"DC": ("DC", None), "Philadelphia": ("PA", "42101"), "Richmond": ("VA", "51760"),
          "Alexandria": ("VA", "51510"), "Cuyahoga": ("OH", "39035"), "Maryland": ("MD", None)}
PARC = ["building_use", "floor_area", "vintage", "stories", "dwelling_units"]
SC = {"resstock": {"all details": None, "parcel record + heating fuel": PARC + ["heating_fuel"], "parcel record": PARC,
                   "footprint + use": ["building_use", "floor_area", "stories"], "use only": ["building_use"], "nothing": []},
      "comstock": {"all details": None, "parcel record": PARC[:4], "footprint + use": ["building_use", "floor_area", "stories"],
                   "use only": ["building_use"], "footprint, no use": ["floor_area", "stories"], "nothing": []}}
WT = {"resstock": pd.Series(dict(building_use=0.174216, floor_area=0.241267, vintage=0.039346, stories=0.038591, dwelling_units=0.082103,
                                 heating_fuel=0.151085, heating_system=0.121108, cooling_system=0.071926, water_heating_fuel=0.080358)),
      "comstock": pd.Series(dict(building_use=0.799523, floor_area=0.096949, vintage=0.011761, stories=0.00952, heating_fuel=0.024976,
                                 heating_system=0.031849, cooling_system=0.012543, water_heating_fuel=0.012879))}
# average distance between two buildings picked at random from the five states (the cost of a blank is this times the weight)
BL = {"resstock": dict(building_use=0.582888, floor_area=0.354089, vintage=0.413447, stories=0.416268, dwelling_units=0.310924,
                       heating_fuel=0.600768, heating_system=0.608361, cooling_system=0.64314, water_heating_fuel=0.559934),
      "comstock": dict(building_use=0.787785, floor_area=0.277341, vintage=0.441715, stories=0.190625, heating_fuel=0.48291,
                       heating_system=0.559635, cooling_system=0.319762, water_heating_fuel=0.520354)}
TH = {"resstock": (0.10, 0.33), "comstock": (0.03, 0.06)}


def raw(prod, st, county=None):
    f = CACHE / f"{prod}_{st}.parquet"
    if not f.exists():
        from microgrid.stock import build_stock_table
        build_stock_table(prod, REL[prod], "amy2018", st, ROOT).table.to_parquet(f)
    df = pd.read_parquet(f)
    if county: df = df[df.location_county == county]
    for c in df.columns:
        if str(df[c].dtype) == "category": df[c] = df[c].astype(str)
    return df.reset_index(drop=True)


def models(prod, st, county=None, vacant=False):
    """One row per model. ComStock: rows of one model merged, weights added. Homes: lived-in only unless vacant=True."""
    df = raw(prod, st, county)
    if prod == "comstock":
        w = df.groupby("model_id")["weight"].sum(); df = df.drop_duplicates("model_id").copy(); df["weight"] = df.model_id.map(w).values
    elif not vacant: df = df[df.tenure != "vacant"]
    df = df[(df[E] > 0) & (df[A] > 0)].reset_index(drop=True); df["weight"] = df.weight.astype(float)
    return df


def place(prod, name, cap=None, seed=0):
    df = models(prod, *PLACES[name])
    if cap and len(df) > cap: df = df.sample(cap, random_state=seed).reset_index(drop=True)
    return df


_sp = {}
def spreads(prod):
    if prod not in _sp:
        f = pd.concat([models(prod, s) for s in S5], ignore_index=True)
        _sp[prod] = {a: float(np.quantile(lg(f, a), .95) - np.quantile(lg(f, a), .05)) for a in WT[prod].index if a in NUM}
    return _sp[prod]


def lg(d, a): return np.log(d[a].astype(float).clip(lower=1).to_numpy())


def dist(t, p, a, sp):
    if a in NUM: return np.minimum(1, np.abs(lg(t, a)[:, None] - lg(p, a)[None, :]) / sp[a]).astype(np.float32)
    if a == "vintage":
        i = {v: k for k, v in enumerate(VORD)}
        return (np.abs(t[a].map(i).to_numpy()[:, None] - p[a].map(i).to_numpy()[None, :]) / 5).astype(np.float32)
    return (t[a].to_numpy()[:, None] != p[a].to_numpy()[None, :]).astype(np.float32)


def cross_score(prod, t, p, known):
    """Score of every building of t against every model of p (two different tables)."""
    wt = WT[prod]; sp = spreads(prod); kn = list(wt.index) if known is None else known
    S = np.zeros((len(t), len(p)), np.float32)
    for a in wt.index: S += np.float32(wt[a]) * (dist(t, p, a, sp) if a in kn else np.float32(BL[prod][a]))
    return S


def match(S, w, K=20):
    """Score matrix -> chances of each candidate (ties with the Kth kept), and the candidate mask."""
    kth = np.partition(S, K - 1, axis=1)[:, K - 1]
    c = S <= kth[:, None] + 1e-7
    P = c * w[None, :]; P = P / P.sum(1, keepdims=True)
    return P, c


def drawn(P, rng): return np.minimum((P.cumsum(1) < rng.random(len(P))[:, None]).sum(1), P.shape[1] - 1)


def wq(v, p, q):
    """Weighted quantile: the smallest value at which the weights add up to the share q."""
    v = np.asarray(v, float); p = np.asarray(p, float); o = np.argsort(v); c = np.cumsum(p[o]); return v[o][min(np.searchsorted(c, q * c[-1]), len(v) - 1)]


class Trial:
    """Leave-one-out within one table: every model is matched to the others."""
    def __init__(s, prod, df):
        s.prod = prod; s.df = df; s.w = df.weight.to_numpy(float); s.wt = WT[prod].copy(); s.attrs = list(s.wt.index)
        s.sp = spreads(prod); s.bl = BL[prod]; s.area = df.floor_area.to_numpy(float); s.n = len(df)
        s.Dm = {a: dist(df, df, a, s.sp) for a in s.attrs}

    def known(s, sc): return s.attrs if SC[s.prod][sc] is None else SC[s.prod][sc]

    def score(s, mask):
        """mask: dict attr -> bool array (True = known), or a list of known attrs."""
        if not isinstance(mask, dict): mask = {a: np.full(s.n, a in mask) for a in s.attrs}
        S = np.zeros((s.n, s.n), np.float32)
        for a in s.attrs: S += np.float32(s.wt[a]) * np.where(mask[a][:, None], s.Dm[a], np.float32(s.bl[a]))
        np.fill_diagonal(S, np.inf); return S

    def val(s, y, area_known=True):
        """Value of model j when used for building i: commercial scaled by floor area where it is known."""
        if s.prod == "comstock":
            ak = np.broadcast_to(np.asarray(area_known), (s.n,))
            return np.where(ak[:, None], (y / s.area)[None, :] * s.area[:, None], y[None, :])
        return np.broadcast_to(y[None, :], (s.n, s.n))


def groups(true, est, rng, n=100, reps=600, q=None):
    """Signed error of the total of n buildings; picked with equal chance without repeats, or by weight q with repeats."""
    out = np.empty(reps)
    for r in range(reps):
        i = rng.choice(len(true), n, replace=q is not None, p=q); out[r] = est[i].sum() / true[i].sum() - 1
    return out


def by_weight(x, q, rng=None, B=300, stat=None):
    """A figure for buildings picked by sample weight: weighted median of x (or weighted mean if stat='mean'),
    with the 5th to 95th percentile from resampling the models (each model's weight times how often it was redrawn)."""
    x = np.asarray(x, float); q = np.asarray(q, float) / np.sum(q)
    f = (lambda qq: wq(x, qq, .5)) if stat is None else (lambda qq: wq(x, qq, stat)) if isinstance(stat, float) else (lambda qq: (x * qq).sum() / qq.sum())
    v = f(q)
    if rng is None: return v
    b = [f(q * np.bincount(rng.integers(0, len(x), len(x)), minlength=len(x))) for _ in range(B)]
    return v, np.quantile(b, .05), np.quantile(b, .95)


def n_eff(q): q = np.asarray(q, float) / np.sum(q); return 1 / (q ** 2).sum()
