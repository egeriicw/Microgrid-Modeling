"""Third-draft trial 3 (second review, findings N2 and N6): apartment buildings, and one building's hourly example for gas.

A. One apartment building (Washington, electricity), matched on a parcel record, against two kinds of "true" building:
   (1) the second draft's test: every home drawn from the building's own candidates (this is how option (c) works, so
       it assumes its answer);
   (2) the second reviewer's test: every home is a twin of ONE real home, sharing its heating fuel, systems and age
       (homes drawn from that home's all-details candidates), while the match still sees only the parcel record.
   For each: the peak shown under (a), (a*) and (c); the annual figure shown; and how often each candidate range holds
   the true annual energy: (c)'s own (repeats of a mix of up to 20 unit models) and (a)'s (one home's range times the
   number of homes), both at the 5th-95th and the 2.5th-97.5th percentile; and how often the range of the peak holds it: (c)'s, (a)'s, and one that runs
   from (c)'s low end to the higher of the two high ends; and (c)'s peak with one home's annual range, as a share
   of the home's figure, put around it.
   The form recommended by the reviewer is: figure, shape and peak as (c), annual range as (a). Form (d) below makes
   that work inside the repeats: in each repeat the building has the hourly shape of a mix of up to 20 drawn unit
   models and the annual energy of one drawn unit model times the number of homes.
B. One building's hourly example (decision 19): the factor that scales the drawn model to the figure shown, for
   electricity and gas; how often the drawn model has no gas although a gas figure is shown; how often the remedy
   (the average of the candidates' gas profiles) would be used; the example's highest hour against the peak shown.
"""
from r2_core import *
from microgrid.profiles import load_profiles
def prof(prod, df, fuel="electricity"):
    col = f"hourly_energy.{fuel}.total"; return load_profiles([str(m) for m in df.model_id], prod, "DC", str(ROOT), columns=[col]).values[col].astype(np.float32)
q3 = lambda x: "%.2f (%.2f to %.2f)" % (np.median(x), *np.quantile(x, [.05, .95]))
print("## A. apartment buildings, DC, electricity. Median (5th to 95th) of shown / true")
d = place("resstock", "DC"); T = Trial("resstock", d); H = prof("resstock", d); y = d[E].to_numpy(float); pk = H.max(1); n = T.n
P, C = match(T.score(T.known("parcel record")), T.w); PA, _ = match(T.score(T.known("all details")), T.w); r = np.random.default_rng(9)
for use, sizes in (("multifamily_5_plus", (10, 50, 200)), ("multifamily_2_to_4", (3,))):
    mf = np.flatnonzero((d.building_use == use).to_numpy()); pm = T.w[mf] / T.w[mf].sum()
    for truth, PT in (("(1) homes from the building's own candidates", P), ("(2) homes that are twins of one real home (share its fuel, systems, age)", PA)):
        for nh in sizes:
            R = {k: [] for k in ("peak a", "peak a*", "peak c", "peak c plain average", "annual a,c", "annual a*")}; cv = np.zeros(12)
            NB = 300
            for i in r.choice(mf, NB, p=pm):
                t = r.multinomial(nh, PT[i]).astype(np.float32) @ H; tp, ta = t.max(), t.sum(); m = min(nh, 20); k = np.flatnonzero(C[i])
                js = r.choice(n, 60, p=P[i]); one = pk[js] * nh; M = (r.multinomial(m, P[i], 60) * (nh / m)).astype(np.float32) @ H; ca = M.sum(1); cp = M.max(1)
                R["peak a"].append(np.median(one) / tp); R["peak a*"].append(one[0] / tp); R["peak c"].append(np.median(cp) / tp); R["peak c plain average"].append(nh * (P[i] @ H).max() / tp)
                R["annual a,c"].append(nh * (P[i] @ y) / ta); R["annual a*"].append(nh * y[js[0]] / ta)
                for a, (l, h) in enumerate(((.05, .95), (.025, .975))):
                    lo, hi = np.quantile(ca, [l, h]); cv[a] += lo <= ta <= hi                                   # (c)'s own annual range
                    cv[2 + a] += nh * wq(y[k], P[i, k], l) <= ta <= nh * wq(y[k], P[i, k], h)                   # (a)'s: one home's range x homes
                lo, hi = np.quantile(cp, [.05, .95]); cv[4] += lo <= tp <= hi; l2, h2 = np.quantile(one, [.05, .95]); cv[5] += l2 <= tp <= h2; cv[6] += lo <= tp <= max(hi, h2)
                lev = y[js] * nh; pd_ = cp * lev / ca                                                          # form (d): shape of the mix, level of one drawn model, in each repeat
                R.setdefault("peak d", []).append(np.median(pd_) / tp); lo, hi = np.quantile(pd_, [.05, .95]); cv[9] += lo <= tp <= hi
                lo, hi = np.quantile(pd_, [.025, .975]); cv[10] += lo <= tp <= hi; lo, hi = np.quantile(lev, [.05, .95]); cv[11] += lo <= ta <= hi
                exh = P[i] @ y; pc_mid = np.median(cp)                                                         # (c)'s peak, with one home's relative annual range
                for a, (l, h) in enumerate(((.05, .95), (.025, .975))): cv[7 + a] += pc_mid * wq(y[k], P[i, k], l) / exh <= tp <= pc_mid * wq(y[k], P[i, k], h) / exh
            cv = 100 * cv / NB
            print(f"{use} {nh} homes, truth {truth}: " + "; ".join(f"{k} {q3(v)}" for k, v in R.items())
                  + f" | ANNUAL RANGE HOLDS TRUTH: (c)'s own 5-95 {cv[0]:.0f}%, 2.5-97.5 {cv[1]:.0f}%; (a)'s (one home's range x homes) 5-95 {cv[2]:.0f}%, 2.5-97.5 {cv[3]:.0f}%"
                  + f" | PEAK RANGE (5-95 of repeats) HOLDS TRUE PEAK: (c) {cv[4]:.0f}%, (a) {cv[5]:.0f}%, from (c)'s low end to the higher of the two high ends {cv[6]:.0f}%; (c)'s peak with one home's relative annual range 5-95 {cv[7]:.0f}%, 2.5-97.5 {cv[8]:.0f}% | FORM (d), in each repeat the mix's shape at one drawn model's level: peak range holds 5-95 {cv[9]:.0f}%, 2.5-97.5 {cv[10]:.0f}%; annual range from its repeats 5-95 {cv[11]:.0f}%", flush=True)
print("\n## B. one building's hourly example, DC. Factor = figure shown (expected value) / drawn model's annual figure")
for prod in ("resstock", "comstock"):
    d = place(prod, "DC"); T = Trial(prod, d); n = T.n; q = T.w / T.w.sum(); He = prof(prod, d); pk = He.max(1); ye = d[E].to_numpy(float)
    for sc in ("all details", "parcel record"):
        P, c = match(T.score(T.known(sc)), T.w); o = []
        for fn, col in (("electricity", E), ("gas", G)):
            y = d[col].to_numpy(float); V = T.val(y, True); ex = (P * V).sum(1); st = []
            for sd in range(5):
                j = drawn(P, np.random.default_rng(sd)); dr = V[np.arange(n), j]; ok = dr > 0; s = ex[ok] / dr[ok]; shown = ex > 0
                none = (~ok) & shown; out = np.zeros(n, bool); out[ok] = (s < .5) | (s > 2)
                st.append([*np.quantile(s, [.05, .5, .95]), ((s < .5) | (s > 2)).mean(), (s > 3).mean(), none[shown].mean(), (none | out)[shown].mean(), ((none | out) * q)[shown].sum() / q[shown].sum(), shown.mean()])
            m = np.mean(st, 0)
            o.append(f"{fn}: factor {m[1]:.2f} ({m[0]:.2f} to {m[2]:.2f}); outside 0.5-2: {100*m[3]:.0f}%; above 3: {100*m[4]:.0f}%; a figure is shown for {100*m[8]:.0f}% of buildings; of those the drawn model has none of the fuel: {100*m[5]:.0f}%; remedy used (none, or factor outside 0.5-2): {100*m[6]:.0f}% (by weight {100*m[7]:.0f}%)")
        sz = (T.area[:, None] / T.area[None, :]) if prod == "comstock" else np.ones((n, n), np.float32); ex = (P * sz * ye[None, :]).sum(1)
        mid = np.array([wq((pk * sz[i])[np.flatnonzero(c[i])], P[i, np.flatnonzero(c[i])], .5) for i in range(n)]); j = drawn(P, np.random.default_rng(0)); b = pk[j] * ex / ye[j]
        print(f"{prod} {sc}: " + " | ".join(o) + f" | electricity: the example's highest hour / the peak shown beside it {q3(b/mid)}", flush=True)
    # gas users: highest gas hour of the three possible gas examples against the true highest hour (parcel record)
    Hg = prof(prod, d, "natural_gas"); yg = d[G].to_numpy(float); P, c = match(T.score(T.known("parcel record")), T.w); sz = (T.area[:, None] / T.area[None, :]) if prod == "comstock" else np.ones((n, n), np.float32)
    ex = (P * sz * yg[None, :]).sum(1); u = np.flatnonzero(yg > 0); pg = Hg.max(1); j = drawn(P, np.random.default_rng(0)); has = (yg[j] > 0)
    avg = ((P * sz) @ Hg).max(1); scaled = np.where(has, pg[j] * ex / np.where(has, yg[j], 1), np.nan); fac = np.where(has, ex / np.where(has, yg[j] * sz[np.arange(n), j], 1), np.nan)
    rem = np.where(has & (fac >= .5) & (fac <= 2), scaled, avg)
    f = lambda v: "%.0f%% (signed %+.0f%%)" % (100 * np.nanmedian(np.abs(v[u] / pg[u] - 1)), 100 * np.nanmedian(v[u] / pg[u] - 1))
    print(f"{prod} parcel record, buildings that use gas: highest gas hour against the true one, typical error: scaled example where the drawn model has gas {f(scaled)} (no example for {100*np.mean(~has[u]):.0f}%); average of the candidates {f(avg)}; the remedy (example, else average) {f(rem)}", flush=True)
