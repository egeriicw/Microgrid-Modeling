"""Third-draft trial 4 (second review, findings N5 and N10; L3): the range of a community worked out by group.

Split-half test as rev3.py: a community of N buildings is taken by weight from one random half of a place's models and
matched, on a parcel record, to the other half. 80 splits, 150 repeats in each. Models are resampled whole for homes and
within NREL's groups with floor area held for commercial buildings (as section 7.2 requires; rev3.py resampled whole
models for both).
A. Three ways to add the chance element of single buildings without drawing a model for every building:
   (Z1) the second draft's formula: one random number z per repeat, used for the total and for every breakdown;
   (Zp) the second reviewer's remedy: an independent z for each finest part (here: building use), the total being the
        sum of the parts, each part floored at zero;
   (M)  counts by chance: for each group of n like buildings, the n buildings are shared out among the group's
        candidates by one multinomial draw. This is the same thing as drawing a model for each of the n buildings, done
        in one step, so parts add up to the total by construction and nothing can go negative.
   Reported: how often the 5th-95th range holds the true total; the same for the parts (by use, parts of 5 buildings or
   more); for Z1 how far the parts' sum is from the total inside one repeat; how often a part goes negative.
B. A described community below the switch (N10): only the number of buildings of each use is given (and, second line,
   also the shares of heating fuel). Every notional building of a use has the pool's models of that use as its
   candidates, with the reweighted weights as chances. Range from repeats as (M). How often it holds the true total.
   Commercial buildings, where the description gives the number and the total floor area of each use, two ways:
   each model's energy per ft2 times the average floor area (biased: small models, which use more per ft2, are drawn
   as often as large ones); and the drawn models as they are, the use then scaled to the stated floor area.
"""
from r2_core import *
def boot(r, b, prod, IDX):
    n = len(b)
    if prod == "resstock": return r.multinomial(n, np.full(n, 1 / n)).astype(float)
    fa = (b.weight * b.floor_area).to_numpy(float); m = np.zeros(n)
    for ix in IDX:
        k = np.bincount(r.integers(0, len(ix), len(ix)), minlength=len(ix)); s = (k * fa[ix]).sum(); m[ix] = k * (fa[ix].sum() / s if s > 0 else 0)
    return m
for prod in ("resstock", "comstock"):
    for name in ("DC", "Philadelphia"):
        d = place(prod, name); kn = SC[prod]["parcel record"]
        if prod == "comstock": d["_g"] = d["in.sampling_region_id"].astype(str) + "|" + d["in.comstock_building_type"].astype(str) + "|" + d["in.size_bin_id"].astype(str)
        for N in (40, 100, 300):
            TT = 80; cv = np.zeros(3); hw = [[], [], []]; pc_ = np.zeros(3); pn = 0; gap = []; neg = np.zeros(2); dcv = np.zeros(2); dhw = [[], []]
            for t in range(TT):
                r = np.random.default_rng(1000 + t); h = r.permutation(len(d)) < len(d) // 2; a = d[h].reset_index(drop=True); b = d[~h].reset_index(drop=True)
                IDX = [np.array(x) for x in b.groupby("_g").indices.values()] if prod == "comstock" else None
                wb = b.weight.to_numpy(float); P, _ = match(cross_score(prod, a, b, kn), wb); yb = b[E].to_numpy(float); ya = a[E].to_numpy(float)
                V = (yb / b.floor_area.to_numpy(float))[None] * a.floor_area.to_numpy(float)[:, None] if prod == "comstock" else np.broadcast_to(yb, P.shape)
                cnt = r.multinomial(N, a.weight.to_numpy(float) / a.weight.sum()); use = np.flatnonzero(cnt); cn = cnt[use]; Pu = P[use]; Vu = V[use]
                us = a.building_use.to_numpy()[use]; U = np.unique(us); sel = [us == u for u in U]; true = (cn * ya[use]).sum(); tp = np.array([(cn * ya[use])[s].sum() for s in sel]); nb = np.array([cn[s].sum() for s in sel])
                ub = b.building_use.to_numpy(); fa_u = {u: (cn * a.floor_area.to_numpy(float)[use])[s].sum() / cn[s].sum() for u, s in zip(U, sel)}
                fuel_t = pd.Series(cn, index=a.heating_fuel.to_numpy()[use]).groupby(level=0).sum() / N if prod == "resstock" else None
                X = np.empty((150, 3)); PT = np.empty((150, 3, len(U))); DX = np.empty((150, 2))
                for k in range(150):
                    m_ = boot(r, b, prod, IDX); Pb = Pu * m_; s = Pb.sum(1, keepdims=True); Pb = np.where(s > 0, Pb / np.where(s > 0, s, 1), Pu)
                    mu = (Pb * Vu).sum(1); var = np.maximum((Pb * Vu ** 2).sum(1) - mu ** 2, 0); z = r.normal()
                    X[k, 0] = (cn * mu).sum() + z * np.sqrt((cn * var).sum()); PT[k, 0] = [(cn * mu)[s].sum() + z * np.sqrt((cn * var)[s].sum()) for s in sel]
                    zp = r.normal(size=len(U)); raw_ = np.array([(cn * mu)[s].sum() + zp[i] * np.sqrt((cn * var)[s].sum()) for i, s in enumerate(sel)]); neg[0] += (raw_ < 0).any()
                    PT[k, 1] = np.maximum(raw_, 0); X[k, 1] = PT[k, 1].sum()
                    dr = (r.multinomial(cn, Pb) * Vu).sum(1); PT[k, 2] = [dr[s].sum() for s in sel]; X[k, 2] = dr.sum()
                    gap.append(PT[k, 0].sum() / X[k, 0] - 1); neg[1] += (PT[k, 0] < 0).any()
                    # B. described community: counts by use only; then with heating-fuel shares as well (homes)
                    wr = wb * m_
                    for v_ in range(2):
                        w2 = wr.copy()
                        if v_ == 1 and prod == "resstock":
                            fb = b.heating_fuel.to_numpy()
                            for _ in range(20):
                                for u, n_u in zip(U, nb): mk = ub == u; w2[mk] *= n_u / max(w2[mk].sum(), 1e-12)
                                for f_, sh in fuel_t.items(): mk = fb == f_; w2[mk] *= sh * N / max(w2[mk].sum(), 1e-12)
                                w2[~np.isin(fb, fuel_t.index)] = 0
                        tot = 0.
                        for u, n_u in zip(U, nb):
                            mk = np.flatnonzero((ub == u) & (w2 > 0))
                            if len(mk) == 0: mk = np.flatnonzero(ub == u); p_ = wb[mk]
                            else: p_ = w2[mk]
                            if not len(mk): continue
                            c_ = r.multinomial(n_u, p_ / p_.sum()); fb_ = b.floor_area.to_numpy(float)[mk]
                            if prod == "resstock": tot += (c_ * yb[mk]).sum()
                            elif v_ == 0: tot += (c_ * yb[mk] / fb_).sum() * fa_u[u]                     # energy per ft2 times the average floor area
                            else: tot += (c_ * yb[mk]).sum() * n_u * fa_u[u] / (c_ * fb_).sum()          # models as they are, scaled to the stated floor area
                        DX[k, v_] = tot
                for j in range(3):
                    lo, hi = np.quantile(X[:, j], [.05, .95]); cv[j] += lo <= true <= hi; hw[j].append((hi - lo) / 2 / np.median(X[:, j]))
                    lo, hi = np.quantile(PT[:, j], [.05, .95], axis=0); big = nb >= 5; pc_[j] += ((lo <= tp) & (tp <= hi))[big].sum()
                pn += (nb >= 5).sum()
                for j in range(2):
                    lo, hi = np.quantile(DX[:, j], [.05, .95]); dcv[j] += lo <= true <= hi; dhw[j].append((hi - lo) / 2 / np.median(DX[:, j]))
            g5, g95 = np.quantile(gap, [.05, .95])
            print(f"{prod} {name} N={N} | total held: Z1 {100*cv[0]/TT:.0f}% (+-{100*np.median(hw[0]):.0f}%), Zp {100*cv[1]/TT:.0f}% (+-{100*np.median(hw[1]):.0f}%), M {100*cv[2]/TT:.0f}% (+-{100*np.median(hw[2]):.0f}%)"
                  f" | parts by use held: Z1 {100*pc_[0]/pn:.0f}%, Zp {100*pc_[1]/pn:.0f}%, M {100*pc_[2]/pn:.0f}% | Z1: parts' sum minus total within a repeat {100*g5:+.1f}% to {100*g95:+.1f}%; repeats with a negative part: Z1 {100*neg[1]/TT/150:.1f}%, Zp before the floor {100*neg[0]/TT/150:.1f}%"
                  f" | DESCRIBED: uses only {100*dcv[0]/TT:.0f}% (+-{100*np.median(dhw[0]):.0f}%)" + (f", uses and heating-fuel shares {100*dcv[1]/TT:.0f}% (+-{100*np.median(dhw[1]):.0f}%)" if prod == "resstock" else
                     f" [each model's energy per ft2 times the average floor area: wrong]; models as they are, scaled to the stated floor area of each use {100*dcv[1]/TT:.0f}% (+-{100*np.median(dhw[1]):.0f}%)"), flush=True)
