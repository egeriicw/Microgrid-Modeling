"""Third-draft trial 1 (second review, findings N1, N3, N8, N9): one building, picked as a real place would be.

rev1.py gave the error of ONE building over the models with equal chance. A commercial model can stand for many real
buildings, so a real building picked at random is a model picked BY SAMPLE WEIGHT. This script gives both.
A. Per place, sector and what is known (20 candidates, expected value): typical error and the error 9 in 10 stay under,
   equal chance and by weight, with the 5th-95th percentile of the by-weight figure from resampling the models; the same
   for gas (buildings that use gas); how often three ranges hold the true value (5th-95th, 2.5th-97.5th, lowest-highest),
   equal chance and by weight; the width of each at the median building; the number of candidates.
B. What matching is compared with (N3): the average of the building's type (times floor area if commercial), and one
   average for every building; one building and a total of 100 picked by weight.
"""
from r2_core import *
pc = lambda x: f"{100*x:.0f}"
def cov(V, P, c, y, idx):
    """For each building in idx: does each range hold y; the range ends relative to the expected value; number of candidates."""
    R = np.empty((len(idx), 10))
    for r, i in enumerate(idx):
        k = np.flatnonzero(c[i]); v, p = V[i, k], P[i, k]; ex = (v * p).sum() / p.sum()
        a = (wq(v, p, .05), wq(v, p, .95)); b = (wq(v, p, .025), wq(v, p, .975)); m = (v.min(), v.max())
        R[r] = [a[0] <= y[i] <= a[1], b[0] <= y[i] <= b[1], m[0] <= y[i] <= m[1], a[0] / ex - 1, a[1] / ex - 1, b[0] / ex - 1, b[1] / ex - 1, m[0] / ex - 1, m[1] / ex - 1, len(k)]
    return R
for name in ("DC", "Philadelphia", "Cuyahoga", "Maryland", "Richmond", "Alexandria"):
    for prod in ("resstock", "comstock"):
        df = place(prod, name, cap=3000); T = Trial(prod, df); q = T.w / T.w.sum(); n = T.n; rb = np.random.default_rng(11)
        print(f"\n## {name} {prod}: {n} models; by weight they carry the information of about {n_eff(q):.0f} models; the 10 heaviest stand for {100*np.sort(q)[-10:].sum():.0f}% of buildings")
        ye = df[E].to_numpy(float); yg = df[G].to_numpy(float)
        for sc in SC[prod]:
            kn = T.known(sc); P, c = match(T.score(kn), T.w); ak = "floor_area" in kn; line = [f"{sc:28s}"]
            for fn, y in (("elec", ye), ("gas", yg)):
                V = T.val(y, ak); ex = (P * V).sum(1); u = np.flatnonzero(y > 0); e = np.abs(ex[u] / y[u] - 1); qu = q[u]
                m, lo, hi = by_weight(e, qu, rb); d = []; dw = []
                for sd in range(5):
                    j = drawn(P, np.random.default_rng(100 + sd)); de = np.abs(V[u, j[u]] / y[u] - 1); d.append(np.median(de)); dw.append(wq(de, qu, .5))
                R = cov(V, P, c, y, u); cw = (R[:, :3] * (qu / qu.sum())[:, None]).sum(0); ce = R[:, :3].mean(0)
                line.append(f"{fn}: one, equal chance {pc(np.median(e))}/{pc(np.quantile(e,.9))} (drawn {pc(np.mean(d))}); BY WEIGHT {pc(m)} ({pc(lo)}-{pc(hi)})/{pc(wq(e,qu,.9))} (drawn {pc(np.mean(dw))})"
                            f"; holds truth 5-95 | 2.5-97.5 | low-high: equal {pc(ce[0])}|{pc(ce[1])}|{pc(ce[2])}, by weight {pc(cw[0])}|{pc(cw[1])}|{pc(cw[2])}")
                if fn == "elec":
                    w_ = [wq(R[:, k], qu, .5) for k in range(3, 9)]; me = np.median(R[:, 3:9], 0)
                    line.append("width at the median building, equal chance: 5-95 %+.0f..%+.0f, 2.5-97.5 %+.0f..%+.0f, low-high %+.0f..%+.0f; by weight: %+.0f..%+.0f, %+.0f..%+.0f, %+.0f..%+.0f; candidates median %d, 90th %d"
                                % (*(100 * me), *(100 * np.array(w_)), np.median(R[:, 9]), np.quantile(R[:, 9], .9)))
            print(" | ".join(line), flush=True)
        # B. simple methods
        same = (df.building_use.to_numpy()[:, None] == df.building_use.to_numpy()[None]) & ~np.eye(n, dtype=bool); fa = T.area; out = []
        for fn, y in (("elec", ye), ("gas", yg)):
            if prod == "comstock": ta = (same @ (T.w * y)) / (same @ (T.w * fa)) * fa; oa = fa * (T.w * y).sum() / (T.w * fa).sum()
            else: ta = (same @ (T.w * y)) / (same @ T.w); oa = np.full(n, (T.w * y).sum() / T.w.sum())
            est = {"type average": ta, "one average for all": oa}
            for sc in (("all details", "parcel record + heating fuel", "parcel record") if prod == "resstock" else ("all details", "parcel record")):
                kn = T.known(sc); P, c = match(T.score(kn), T.w); est["matching, " + sc] = (P * T.val(y, True)).sum(1)
            u = y > 0
            for lab, x in est.items():
                e = np.abs(x[u] / y[u] - 1); r = np.random.default_rng(4); g = np.abs(groups(y, x, r, q=q, reps=2000)); m, lo, hi = by_weight(e, q[u], rb)
                out.append(f"{fn}, {lab}: one equal {pc(np.median(e))}, by weight {pc(m)} ({pc(lo)}-{pc(hi)}); hundred by weight {pc(np.median(g))}/{pc(np.quantile(g,.9))}")
        print("   SIMPLE METHODS (gas: one building over buildings that use gas) || " + " || ".join(out), flush=True)
