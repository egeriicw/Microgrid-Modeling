"""Revision trial 4 (review finding H3, decisions 6, 17 and 19; M6): hourly figures, Washington, electricity.

A. One building: which hourly profile is shown beside an annual figure that is the expected value?
   (i) the drawn model's profile as it is (hours do not add up to the annual figure shown);
   (ii) the drawn model's profile scaled so that it adds up to the expected annual figure;
   (iii) the average of the candidates' profiles (adds up, but is too smooth);
   and the peak stated separately as the middle of the candidates' peaks.
B. One apartment building of 50 homes, against 50 homes each drawn from that building's own candidates:
   (a) one unit model for all homes; (b) mixed shape, annual energy of the one drawn model;
   (c) mixed shape and mixed annual energy (the plain average of the candidates);
   (c-repeats) as (c), with the peak taken as the middle of 40 repeats, each repeat mixing 20 freshly drawn unit models;
   (a-repeats) as (a), with the peak taken as the middle of 40 repeats (the figure decision 6 would show).
C. Lived-in models times the vacancy factor against stage 1's total of all homes, hour by hour (M6).
"""
from rev_core import *
from microgrid.profiles import load_profiles
import warnings; warnings.filterwarnings("ignore")
COL = "hourly_energy.electricity.total"; ROOT = "/home/user/microgrid-data"
def prof(prod, df): return load_profiles([str(m) for m in df.model_id], prod, "DC", ROOT, columns=[COL]).values[COL].astype(np.float32)
q3 = lambda x: "%.2f (%.2f to %.2f)" % (np.median(x), *np.quantile(x, [.05, .95]))
print("## A. one building's peak, against its true peak: typical error, and typical signed error")
keep = {}
for prod in ("resstock", "comstock"):
    df = place(prod, "DC"); H = prof(prod, df); T = Trial(prod, df); y = df[E].to_numpy(float); pk = H.max(1); keep[prod] = (df, H, T)
    print(prod, H.shape, "annual check", float(np.median(H.sum(1) / y)))
    for sc in ("all details", "parcel record"):
        P, c = match(T.score(T.known(sc)), T.w); sz = (T.area[:, None] / T.area[None, :]) if prod == "comstock" else np.ones((T.n, T.n), np.float32)
        ex = (P * sz * y[None, :]).sum(1); blend = ((P * sz) @ H).max(1)
        mid = np.array([wq((pk * sz[i])[np.flatnonzero(c[i])], P[i, np.flatnonzero(c[i])], .5) for i in range(T.n)])
        o = []
        for sd in range(5):
            j = drawn(P, np.random.default_rng(sd)); i = np.arange(T.n); asis = pk[j] * sz[i, j]; scaled = pk[j] * ex / y[j]
            o.append([np.median(np.abs(asis / pk - 1)), np.median(asis / pk - 1), np.median(np.abs(scaled / pk - 1)), np.median(scaled / pk - 1)])
        m = 100 * np.mean(o, 0); f = lambda v: f"{100*np.median(np.abs(v/pk-1)):.0f}% ({100*np.median(v/pk-1):+.0f}%)"
        print(f"{prod} {sc}: (i) drawn as it is {m[0]:.0f}% ({m[1]:+.0f}%) | (ii) drawn, scaled to the expected annual figure {m[2]:.0f}% ({m[3]:+.0f}%) | (iii) average of candidates {f(blend)} | middle of the candidates' peaks {f(mid)}", flush=True)
print("\n## B. apartment buildings of 50 homes (DC, 5 or more homes, parcel record): peak and annual energy against 50 homes each drawn from the building's candidates. Median (5th to 95th)")
L, HL, T = keep["resstock"]; y = L[E].to_numpy(float); P, _ = match(T.score(T.known("parcel record")), T.w)
mf = np.flatnonzero((L.building_use == "multifamily_5_plus").to_numpy()); pw = T.w[mf] / T.w[mf].sum(); rng = np.random.default_rng(5); n = len(L); print("apartment models", len(mf))
BLEND = P[mf] @ HL; bi = {m: k for k, m in enumerate(mf)}
for nb in (1, 5, 20, 100):
    r = {k: [] for k in ("a", "b", "c", "crep", "arep", "ann_a", "ann_c", "ann_c20")}
    for _ in range(200):
        t = rng.choice(mf, nb, p=pw); cnt = np.zeros(n); one = np.zeros(8760); mb = np.zeros(8760); mc = np.zeros(8760)
        for i in t:
            cnt += rng.multinomial(50, P[i]); j = rng.choice(n, p=P[i]); bl = BLEND[bi[i]]
            one += 50 * HL[j]; mc += 50 * bl; mb += 50 * bl * y[j] / bl.sum()
        tr = cnt.astype(np.float32) @ HL; tp = tr.max(); pa = []; pc = []; an = []
        for _r in range(40):
            c20 = np.zeros(n); c1 = np.zeros(n)
            for i in t: c20 += rng.multinomial(20, P[i]) * 2.5; c1[rng.choice(n, p=P[i])] += 50
            x = c20.astype(np.float32) @ HL; pc.append(x.max()); an.append(x.sum()); pa.append((c1.astype(np.float32) @ HL).max())
        r["a"].append(one.max() / tp); r["b"].append(mb.max() / tp); r["c"].append(mc.max() / tp); r["crep"].append(np.median(pc) / tp); r["arep"].append(np.median(pa) / tp)
        r["ann_a"].append(one.sum() / tr.sum()); r["ann_c"].append(mc.sum() / tr.sum()); r["ann_c20"].append(an[0] / tr.sum())
    print(f"{nb} x 50 homes | PEAK (a) one model {q3(r['a'])}; (a) middle of repeats {q3(r['arep'])}; (b) mixed shape, drawn annual {q3(r['b'])}; (c) mixed shape and annual {q3(r['c'])}; (c) middle of repeats of 20 drawn {q3(r['crep'])}"
          f" | ANNUAL (a) one model {q3(r['ann_a'])}; (c) average of candidates {q3(r['ann_c'])}; one repeat of 20 drawn {q3(r['ann_c20'])}", flush=True)
print("\n## C. DC homes: lived-in models x vacancy factor against all models (stage 1), hour by hour")
d = models("resstock", "DC", vacant=True); v = (d.tenure == "vacant").to_numpy(); w = d.weight.to_numpy(float); Hh = prof("resstock", d).astype(float)
allh = w @ Hh; lv = w[~v] @ Hh[~v]; f = allh.sum() / lv.sum(); rr = lv * f / allh - 1
print(f"lived-in homes scaled by {f:.3f} to the annual total of all homes (the same total the vacancy factor gives); annual equal by construction; single hours {100*rr.min():+.1f}% to {100*rr.max():+.1f}%, average size {100*np.abs(rr).mean():.1f}%, peak {100*((lv*f).max()/allh.max()-1):+.1f}%")
