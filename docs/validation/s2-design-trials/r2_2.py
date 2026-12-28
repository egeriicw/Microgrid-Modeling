"""Third-draft trial 2 (second review, finding N1 carried through; N8): every single-building statement of the design
again for buildings picked BY SAMPLE WEIGHT, beside the equal-chance figure the second draft gave.
A. Labels in six places: share of fully described buildings labelled close, and the typical error by label.
B. Number of candidates (1, 5, 20, 50), all details known.
C. Weights from data, all equal, and "same use, then nearest floor area".
D. All fuels together, one building.
E. Peaks (Washington): one building; a hundred picked by weight.
F. The range of a total of 1, 2, 5, 10, 30 and 100 buildings from repeats (models resampled whole, one candidate drawn per
   building): how often the 5th-95th and the 2.5th-97.5th percentile of the repeats hold the true total, and for one
   building the 2.5th-97.5th percentile of its candidates. Buildings picked by weight; parcel record.
"""
from r2_core import *
pc = lambda x: f"{100*x:.0f}"
LAB = ["close", "fair", "loose"]
print("## A. LABELS, by weight (equal chance in brackets). Electricity; gas over buildings that use gas. Expected value; drawn model after the slash")
for prod in ("resstock", "comstock"):
    for name in PLACES:
        df = place(prod, name, cap=3000); T = Trial(prod, df); ye = df[E].to_numpy(float); yg = df[G].to_numpy(float); rng = np.random.default_rng(1); q = T.w / T.w.sum()
        L = []; EX = []; DR = []; GX = []; YE = []; YG = []; W_ = []; sh = None
        for sc in list(SC[prod]) + ["rand"] * 4:
            mask = {a: rng.random(T.n) < .5 for a in T.attrs} if sc == "rand" else {a: np.full(T.n, a in T.known(sc)) for a in T.attrs}
            S = T.score(mask); P, c = match(S, T.w); s = (P * np.where(c, S, 0)).sum(1); ak, uk = mask["floor_area"], mask["building_use"]
            Ve = T.val(ye, ak); Vg = T.val(yg, ak); j = drawn(P, rng)
            l = np.where(s < TH[prod][0], 0, np.where(s < TH[prod][1], 1, 2))
            if prod == "comstock": l[~ak | ~uk] = 2
            if sc == "all details": sh = ((l == 0) * q).sum(), (l == 0).mean()
            L.append(l); EX.append((P * Ve).sum(1)); DR.append(Ve[np.arange(T.n), j]); GX.append((P * Vg).sum(1)); YE.append(ye); YG.append(yg); W_.append(T.w)
        L, EX, DR, GX, YE, YG, W_ = map(np.concatenate, (L, EX, DR, GX, YE, YG, W_))
        def med(est, y, k):
            m = k & (y > 0)
            return f"{pc(wq(np.abs(est[m]/y[m]-1), W_[m], .5))} ({pc(np.median(np.abs(est[m]/y[m]-1)))})" if m.sum() > 20 else "-"
        out = [f"{prod} {name} ({len(df)}): close when all known {pc(sh[0])}% ({pc(sh[1])}%)"]
        sets = [(LAB[k], L == k) for k in range(3)] + ([("USE AND SIZE KNOWN (two labels)", L < 2)] if prod == "comstock" else [])
        for lab, k in sets: out.append(f"{lab}: elec {med(EX,YE,k)} / drawn {med(DR,YE,k)}; gas {med(GX,YG,k)}")
        print(" | ".join(out), flush=True)
def cover3(T, P, c, V, y, q):
    R = np.empty((T.n, 3))
    for i in range(T.n):
        k = np.flatnonzero(c[i]); v, p = V[i, k], P[i, k]
        R[i] = [wq(v, p, .05) <= y[i] <= wq(v, p, .95), wq(v, p, .025) <= y[i] <= wq(v, p, .975), v.min() <= y[i] <= v.max()]
    return "|".join(pc(x) for x in (R * q[:, None]).sum(0)) + " (" + "|".join(pc(x) for x in R.mean(0)) + ")"
print("\n## B. NUMBER OF CANDIDATES, all details, electricity, by weight (equal chance in brackets): one building expected value; drawn; range holds truth 5-95|2.5-97.5|low-high")
TR = {}
for name in ("DC", "Philadelphia", "Cuyahoga", "Maryland"):
    for prod in ("resstock", "comstock"):
        if prod == "resstock" and name in ("Cuyahoga", "Maryland"): continue
        df = place(prod, name); T = Trial(prod, df); TR[name, prod] = T; y = df[E].to_numpy(float); S = T.score(T.attrs); V = T.val(y, True); q = T.w / T.w.sum()
        for K in (1, 5, 20, 50):
            P, c = match(S, T.w, K); e = np.abs((P * V).sum(1) / y - 1); d = []; de_ = []
            for sd in range(5): j = drawn(P, np.random.default_rng(sd)); x = np.abs(V[np.arange(T.n), j] / y - 1); d.append(wq(x, q, .5)); de_.append(np.median(x))
            print(f"{name} {prod} K={K}: expected {pc(wq(e,q,.5))} ({pc(np.median(e))}); drawn {pc(np.mean(d))} ({pc(np.mean(de_))}); holds {cover3(T,P,c,V,y,q) if K>1 else '-'}", flush=True)
print("\n## C. WEIGHTS, 20 candidates, electricity, one building expected value by weight with its 5th-95th from resampling (equal chance in brackets): all details / parcel record")
for (name, prod), T in TR.items():
    if prod != "comstock": continue
    y = T.df[E].to_numpy(float); q = T.w / T.w.sum(); data = T.wt.copy(); rb = np.random.default_rng(5)
    rules = {"from data": data, "all equal": pd.Series(1 / len(data), index=data.index),
             "same use, then nearest floor area": pd.Series({a: (.999 if a == "building_use" else .001 if a == "floor_area" else 0.) for a in data.index})}
    for lab, w_ in rules.items():
        T.wt = w_; o = []
        for sc in ("all details", "parcel record"):
            P, c = match(T.score(T.known(sc)), T.w); e = np.abs((P * T.val(y, True)).sum(1) / y - 1); m, lo, hi = by_weight(e, q, rb)
            g = np.abs(groups(y, (P * T.val(y, True)).sum(1), np.random.default_rng(2), q=q))
            o.append(f"{pc(m)} ({pc(lo)}-{pc(hi)}) [{pc(np.median(e))}], hundred {pc(np.median(g))}")
        print(f"{name} {prod} {lab}: " + " / ".join(o), flush=True)
    T.wt = data
print("\n## D. ALL FUELS, one building, expected value, by weight (equal chance)")
for (name, prod), T in TR.items():
    y = T.df[A].to_numpy(float); q = T.w / T.w.sum(); o = []
    for sc in ("all details", "parcel record"):
        P, c = match(T.score(T.known(sc)), T.w); e = np.abs((P * T.val(y, True)).sum(1) / y - 1); o.append(f"{sc} {pc(wq(e,q,.5))} ({pc(np.median(e))})")
    print(name, prod, "; ".join(o), flush=True)
print("\n## E. PEAKS, Washington, electricity")
from microgrid.profiles import load_profiles
COL = "hourly_energy.electricity.total"
for prod in ("resstock", "comstock"):
    T = TR["DC", prod]; df = T.df; H = load_profiles([str(m) for m in df.model_id], prod, "DC", str(ROOT), columns=[COL]).values[COL].astype(np.float32)
    y = df[E].to_numpy(float); pk = H.max(1); q = T.w / T.w.sum(); n = T.n; hod = H.argmax(1) % 24; rb = np.random.default_rng(8)
    for sc in ("all details", "parcel record"):
        P, c = match(T.score(T.known(sc)), T.w); sz = (T.area[:, None] / T.area[None, :]) if prod == "comstock" else np.ones((n, n), np.float32)
        ex = (P * sz * y[None, :]).sum(1); blend = ((P * sz) @ H).max(1)
        mid = np.array([wq((pk * sz[i])[np.flatnonzero(c[i])], P[i, np.flatnonzero(c[i])], .5) for i in range(n)]); o = {k: [] for k in ("asis", "scaled", "hr")}
        for sd in range(5):
            j = drawn(P, np.random.default_rng(sd)); i = np.arange(n); a = np.abs(pk[j] * sz[i, j] / pk - 1); b = np.abs(pk[j] * ex / y[j] / pk - 1); h = np.abs((hod[j] - hod + 12) % 24 - 12)
            o["asis"].append((wq(a, q, .5), np.median(a))); o["scaled"].append((wq(b, q, .5), np.median(b))); o["hr"].append((wq(h, q, .5), np.median(h)))
        f = lambda v: "%s (%s)" % (pc(wq(np.abs(v / pk - 1), q, .5)), pc(np.median(np.abs(v / pk - 1)))); g = lambda k: "%s (%s)" % tuple(pc(x) if k != "hr" else f"{x:.0f}h" for x in np.mean(o[k], 0))
        mm, lo, hi = by_weight(np.abs(mid / pk - 1), q, rb)
        line = f"{prod} {sc}: ONE by weight (equal chance): drawn as it is {g('asis')}, scaled example {g('scaled')}, average of candidates {f(blend)}, middle of candidates' peaks {f(mid)} [{pc(lo)}-{pc(hi)}], hour of day off {g('hr')}"
        r = np.random.default_rng(3); cu = P.cumsum(1); eg = []; cov = cov2 = 0; Gn = 200; hg = []
        for _ in range(Gn):
            ix = r.choice(n, 100, p=q); t = H[ix].sum(0); tp = t.max(); pks = []
            for rr in range(40):
                d = np.minimum((cu[ix] < r.random(100)[:, None]).sum(1), n - 1); p_ = (H[d] * sz[ix, d][:, None]).sum(0); pks.append(p_.max())
                if rr == 0: hg.append(abs((p_.argmax() % 24 - t.argmax() % 24 + 12) % 24 - 12))
            eg.append(np.median(pks) / tp - 1); lo, hi = np.quantile(pks, [.05, .95]); cov += lo <= tp <= hi; lo, hi = np.quantile(pks, [.025, .975]); cov2 += lo <= tp <= hi
        eg = np.array(eg)
        print(line + f" | HUNDRED by weight, middle of 40 repeats: typical {100*np.median(np.abs(eg)):.1f}%, 9 in 10 within {100*np.quantile(np.abs(eg),.9):.1f}%, bias {100*np.mean(eg):+.1f}%, hour off {np.median(hg):.0f}h, range of repeats holds true peak 5-95 {100*cov/Gn:.0f}%, 2.5-97.5 {100*cov2/Gn:.0f}%", flush=True)
print("\n## F. RANGE OF A SMALL TOTAL from repeats, parcel record, electricity, by weight: holds truth 5-95 / 2.5-97.5 of repeats (half-width of each)")
for (name, prod), T in TR.items():
    if name not in ("DC", "Philadelphia"): continue
    y = T.df[E].to_numpy(float); q = T.w / T.w.sum(); n = T.n; P, c = match(T.score(T.known("parcel record")), T.w); V = T.val(y, True); r = np.random.default_rng(6); R = 200
    B = r.multinomial(n, np.full(n, 1 / n), R).astype(np.float32); o = []
    for N in (1, 2, 5, 10, 30, 100):
        Gn = 300; cv = np.zeros(3); hw = [[], []]
        for g in range(Gn):
            ix = r.choice(n, N, p=q); t = y[ix].sum(); x = np.empty(R)
            for k in range(R):
                Pb = P[ix] * B[k]; z = Pb.sum(1, keepdims=True); Pb = np.where(z > 0, Pb / np.where(z > 0, z, 1), P[ix])
                j = np.minimum((Pb.cumsum(1) < r.random(N)[:, None]).sum(1), n - 1); x[k] = V[ix, j].sum()
            for a, (l, h) in enumerate(((.05, .95), (.025, .975))):
                lo, hi = np.quantile(x, [l, h]); cv[a] += lo <= t <= hi; hw[a].append((hi - lo) / 2 / np.median(x))
            if N == 1:
                i = ix[0]; k = np.flatnonzero(c[i]); cv[2] += wq(V[i, k], P[i, k], .025) <= t <= wq(V[i, k], P[i, k], .975)
        o.append(f"N={N}: {100*cv[0]/Gn:.0f}% / {100*cv[1]/Gn:.0f}% (+-{100*np.median(hw[0]):.0f}% / {100*np.median(hw[1]):.0f}%)" + (f", candidates' 2.5-97.5: {100*cv[2]/Gn:.0f}%" if N == 1 else ""))
    print(name, prod, " | ".join(o), flush=True)
