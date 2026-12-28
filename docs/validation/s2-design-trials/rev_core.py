"""Shared code for the revision trials (rev1 to rev5), written after the independent review.

One rule for distances, as the design states it: differences of logarithms are divided by the FIVE-STATE spread
(5th to 95th percentile), not by the place's own spread. The earlier scripts (loo.py, loo3.py, loo5.py, peak.py)
used the place's own spread; their outputs are kept for the record and are superseded by rev*.out.

Reads the stock tables written by load.py, and lmg.pkl (weights) and blank.pkl (blank costs), from the scratch folder.
"""
import numpy as np, pandas as pd

D = "/tmp/claude-0/s/860392299053/scratchpad/s2-design/"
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
LMG = pd.read_pickle(D + "lmg.pkl"); BL = pd.read_pickle(D + "blank.pkl")
WT = {p: LMG["5 states", p]["weight"] for p in ("resstock", "comstock")}
TH = {"resstock": (0.10, 0.33), "comstock": (0.03, 0.06)}


def raw(prod, st, county=None):
    df = pd.read_parquet(D + f"{prod}_{st}.parquet")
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


def match(S, w, K=20):
    """Score matrix -> chances of each candidate (ties with the Kth kept), and the candidate mask."""
    kth = np.partition(S, K - 1, axis=1)[:, K - 1]
    c = S <= kth[:, None] + 1e-7
    P = c * w[None, :]; P = P / P.sum(1, keepdims=True)
    return P, c


def drawn(P, rng): return np.minimum((P.cumsum(1) < rng.random(len(P))[:, None]).sum(1), P.shape[1] - 1)


def wq(v, p, q):
    o = np.argsort(v); c = np.cumsum(p[o]); return v[o][min(np.searchsorted(c, q * c[-1]), len(v) - 1)]


class Trial:
    """Leave-one-out within one table: every model is matched to the others."""
    def __init__(s, prod, df):
        s.prod = prod; s.df = df; s.w = df.weight.to_numpy(float); s.wt = WT[prod]; s.attrs = list(s.wt.index)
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
