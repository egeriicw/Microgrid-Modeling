"""Revision trial 2: labels in six places and the ranges, five-state spread, 20 candidates.

Labels: every model under each set of known details plus four rounds of random blanks (as loo5.py), labelled by the
thresholds of decision 2. Reports the share labelled close when every detail is known, and the typical error of the
EXPECTED VALUE (figure shown) and of the drawn model, by label; for commercial also with two labels (M4).
Ranges: how often one building's 5th-95th range and its lowest-to-highest range hold the true value (decision 3),
and the range of a total of 100 from full repeats (models resampled and a draw).
"""
from rev_core import *
import warnings; warnings.filterwarnings("ignore")
LAB = ["close", "fair", "loose"]
print("## LABELS. share close | electricity one building typical error by label: expected value (drawn) | gas, gas users, expected value | total of 100 within a label, expected value, picked by weight")
for prod in ("resstock", "comstock"):
    for name in PLACES:
        df = place(prod, name, cap=3000); T = Trial(prod, df); ye = df[E].to_numpy(float); yg = df[G].to_numpy(float); rng = np.random.default_rng(1)
        L = []; EX = []; DR = []; GX = []; YE = []; YG = []; W_ = []; sh = None; pct = None
        for sc in list(SC[prod]) + ["rand"] * 4:
            mask = {a: rng.random(T.n) < .5 for a in T.attrs} if sc == "rand" else {a: np.full(T.n, a in T.known(sc)) for a in T.attrs}
            S = T.score(mask); P, c = match(S, T.w); s = (P * np.where(c, S, 0)).sum(1); ak, uk = mask["floor_area"], mask["building_use"]
            Ve = T.val(ye, ak); Vg = T.val(yg, ak); j = drawn(P, rng)
            l = np.where(s < TH[prod][0], 0, np.where(s < TH[prod][1], 1, 2))
            if prod == "comstock": l[~ak | ~uk] = 2
            if sc == "all details": sh = (l == 0).mean(); pct = np.quantile(s, [.5, .75, .9])
            L.append(l); EX.append((P * Ve).sum(1)); DR.append(Ve[np.arange(T.n), j]); GX.append((P * Vg).sum(1)); YE.append(ye); YG.append(yg); W_.append(T.w)
        L, EX, DR, GX, YE, YG, W_ = map(np.concatenate, (L, EX, DR, GX, YE, YG, W_))
        def med(est, y, k): m = (k) & (y > 0); return f"{100*np.median(np.abs(est[m]/y[m]-1)):.0f}" if m.sum() > 20 else "-"
        def t100(k):
            i = np.flatnonzero(k)
            if len(i) < 300: return "too few"
            g = groups(YE[i], EX[i], rng, q=W_[i] / W_[i].sum(), reps=400); return f"{100*np.median(np.abs(g)):.0f}/{100*np.quantile(np.abs(g),.9):.0f}"
        out = [f"{prod} {name} ({len(df)}): close when all known {100*sh:.0f}% (score median/75th/90th {pct[0]:.3f}/{pct[1]:.3f}/{pct[2]:.3f})"]
        for k in range(3): out.append(f"{LAB[k]}: elec {med(EX,YE,L==k)} ({med(DR,YE,L==k)}), gas {med(GX,YG,L==k)}, T100 {t100(L==k)}")
        if prod == "comstock": out.append(f"TWO LABELS, use and size known: elec {med(EX,YE,L<2)} ({med(DR,YE,L<2)}), gas {med(GX,YG,L<2)}, T100 {t100(L<2)}")
        print(" | ".join(out), flush=True)
print("\n## RANGES. one building: 5th-95th holds truth / lowest-to-highest holds truth (electricity; gas users) | total of 100, full repeats (models resampled + draw): holds truth, half-width")
for prod in ("resstock", "comstock"):
    for name in ("DC", "Philadelphia", "Cuyahoga"):
        df = place(prod, name, cap=3000); T = Trial(prod, df); n = T.n
        for sc in ("all details", "parcel record"):
            kn = T.known(sc); P, c = match(T.score(kn), T.w); o = []
            for col in (E, G):
                y = df[col].to_numpy(float); V = T.val(y, True); a = b = m = 0
                for i in range(n):
                    if y[i] <= 0: continue
                    k = np.flatnonzero(c[i]); v, p = V[i, k], P[i, k]; m += 1
                    a += wq(v, p, .05) <= y[i] <= wq(v, p, .95); b += v.min() <= y[i] <= v.max()
                o.append(f"{100*a/m:.0f}% / {100*b/m:.0f}%")
            y = df[E].to_numpy(float); V = T.val(y, True); rng = np.random.default_rng(3); cv = 0; hw = []; Gn, R = 200, 200
            B = rng.multinomial(n, np.full(n, 1 / n), R).astype(np.float32)
            for g in range(Gn):
                ix = rng.choice(n, 100, replace=False); t = y[ix].sum(); x = np.empty(R)
                for r in range(R):
                    Pb = P[ix] * B[r]; z = Pb.sum(1, keepdims=True); Pb = np.where(z > 0, Pb / np.where(z > 0, z, 1), P[ix])
                    j = np.minimum((Pb.cumsum(1) < rng.random(100)[:, None]).sum(1), n - 1); x[r] = V[ix, j].sum()
                lo, hi = np.quantile(x, [.05, .95]); cv += lo <= t <= hi; hw.append((hi - lo) / 2 / np.median(x))
            print(f"{prod} {name} {sc}: elec {o[0]}; gas {o[1]} | T100 {100*cv/Gn:.0f}%, half-width {100*np.median(hw):.1f}%", flush=True)
