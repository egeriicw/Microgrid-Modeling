"""Revision trial 6 (review finding M5): the tables of 5.2, 5.3, 5.4 and 5.5 again under the one distance rule.

The first draft's tables for the number of candidates, for scaling and for wider pools came from runs that divided by
the place's own spread, and two of them used 5 candidates. Here: five-state spread, and 20 candidates unless stated.
A. Number of candidates 1, 5, 20, 50: error of the drawn model and of the expected value; how often a building's
   5th-95th and lowest-to-highest ranges hold the truth; how often the range of a total of 100 holds the truth.
B. Scaling by floor area or not: total of all, and the typical error of a total of 100 (expected value).
C. Philadelphia homes matched to Philadelphia, to the rest of Pennsylvania, and to all of Pennsylvania.
D. Weights from data, all equal, and "same use then nearest floor area" (commercial).
"""
from rev_core import *
import warnings; warnings.filterwarnings("ignore")
def cover(T, P, c, V, y):
    a = b = 0
    for i in range(T.n):
        k = np.flatnonzero(c[i]); v, p = V[i, k], P[i, k]; a += wq(v, p, .05) <= y[i] <= wq(v, p, .95); b += v.min() <= y[i] <= v.max()
    return 100 * a / T.n, 100 * b / T.n
def t100cover(P, V, y, rng, G=150, R=150):
    n = len(y); cv = 0; cu = P.cumsum(1)
    for g in range(G):
        ix = rng.choice(n, 100, replace=False); x = np.empty(R)
        for r in range(R): j = np.minimum((cu[ix] < rng.random(100)[:, None]).sum(1), n - 1); x[r] = V[ix, j].sum()
        lo, hi = np.quantile(x, [.05, .95]); cv += lo <= y[ix].sum() <= hi
    return 100 * cv / G
print("## A. number of candidates, all details known, electricity")
TR = {}
for name in ("DC", "Philadelphia"):
    for prod in ("resstock", "comstock"):
        df = place(prod, name); T = Trial(prod, df); TR[name, prod] = T; y = df[E].to_numpy(float); S = T.score(T.attrs); V = T.val(y, True); rng = np.random.default_rng(7)
        for K in (1, 5, 20, 50):
            P, c = match(S, T.w, K); ex = (P * V).sum(1); o = []
            for sd in range(5): j = drawn(P, np.random.default_rng(sd)); o.append(np.median(np.abs(V[np.arange(T.n), j] / y - 1)))
            c5, cm = cover(T, P, c, V, y) if K > 1 else (float("nan"),) * 2
            print(f"{name} {prod} K={K}: one building typical error drawn {100*np.mean(o):.0f}%, expected value {100*np.median(np.abs(ex/y-1)):.0f}% | range holds truth: 5th-95th {c5:.0f}%, lowest-highest {cm:.0f}% | total of 100, draws: {t100cover(P,V,y,rng) if K>1 else float('nan'):.0f}%", flush=True)
print("\n## B. scaling by floor area (20 candidates, expected value, electricity): total of all | total of 100 by weight typical error")
for (name, prod), T in TR.items():
    y = T.df[E].to_numpy(float); q = T.w / T.w.sum()
    for sc in ("all details", "parcel record"):
        P, c = match(T.score(T.known(sc)), T.w); o = []
        for lab, V in (("scaled", (y / T.area)[None, :] * T.area[:, None]), ("not scaled", np.broadcast_to(y[None, :], (T.n, T.n)))):
            ex = (P * V).sum(1); g = groups(y, ex, np.random.default_rng(2), q=q); ge = groups(y, ex, np.random.default_rng(2))
            o.append(f"{lab}: all {100*((T.w*ex).sum()/(T.w*y).sum()-1):+.1f}%, T100 by weight {100*np.median(np.abs(g)):.1f}% (equal chance {100*np.median(np.abs(ge)):.1f}%)")
        print(f"{name} {prod} {sc} | " + " | ".join(o), flush=True)
print("\n## C. Philadelphia homes: where the models come from (20 candidates, expected value). Total of all homes, electricity / gas / all fuels; one building typical error, electricity")
ph = place("resstock", "Philadelphia"); pa = models("resstock", "PA"); rest = pa[~pa.model_id.isin(ph.model_id)].reset_index(drop=True); both = pd.concat([ph, rest], ignore_index=True)
sp = spreads("resstock"); wt = WT["resstock"]; bl = BL["resstock"]
for lab, pool, same in (("Philadelphia's own", ph, True), ("the rest of Pennsylvania", rest, False), ("all of Pennsylvania", both, True)):
    for sc in ("all details", "parcel record", "use only"):
        kn = list(wt.index) if SC["resstock"][sc] is None else SC["resstock"][sc]; S = np.zeros((len(ph), len(pool)), np.float32)
        for a in wt.index: S += np.float32(wt[a]) * (dist(ph, pool, a, sp) if a in kn else np.float32(bl[a]))
        if same: S[np.arange(len(ph)), np.arange(len(ph))] = np.inf
        P, c = match(S, pool.weight.to_numpy(float)); w = ph.weight.to_numpy(float); o = []
        for col in (E, G, A): o.append(f"{100*((w*(P@pool[col].to_numpy(float))).sum()/(w*ph[col].to_numpy(float)).sum()-1):+.1f}%")
        print(f"matched to {lab} ({len(pool)} models), {sc}: total {' / '.join(o)}; one building {100*np.median(np.abs((P@pool[E].to_numpy(float))/ph[E].to_numpy(float)-1)):.0f}%", flush=True)
print("\n## D. weights (20 candidates, all details / parcel record): one building drawn, expected value; total of 100 by weight, expected value. Electricity")
for (name, prod), T in TR.items():
    y = T.df[E].to_numpy(float); q = T.w / T.w.sum(); data = T.wt.copy()
    rules = {"from data": data, "all equal": pd.Series(1 / len(data), index=data.index)}
    if prod == "comstock": rules["same use, then nearest floor area"] = pd.Series({a: (.999 if a == "building_use" else .001 if a == "floor_area" else 0.) for a in data.index})
    for lab, w_ in rules.items():
        T.wt = w_; o = []
        for sc in ("all details", "parcel record"):
            P, c = match(T.score(T.known(sc)), T.w); V = T.val(y, True); ex = (P * V).sum(1); d = []
            for sd in range(5): j = drawn(P, np.random.default_rng(sd)); d.append(np.median(np.abs(V[np.arange(T.n), j] / y - 1)))
            g = groups(y, ex, np.random.default_rng(2), q=q); o.append(f"{100*np.mean(d):.0f}%, {100*np.median(np.abs(ex/y-1)):.0f}%; {100*np.median(np.abs(g)):.1f}%")
        print(f"{name} {prod} {lab}: " + " / ".join(o), flush=True)
    T.wt = data
