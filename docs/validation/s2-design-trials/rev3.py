"""Revision trial 3 (review finding H2): the range of a small community worked out by group.

Split-half test, as the reviewer's: a community of N buildings is taken (by weight) from one random half of a place's
models and matched, on a parcel record, to the other half. 60 repeats of the split; 100 repeats inside each for the range.
Three ranges of the community's electricity total are compared:
  (1) by group as first drafted: models resampled only;
  (2) by group with the per-building part added: in each repeat, total = sum of expected values
      + z x sqrt(sum over buildings of the variance of the building's value over its candidates), z a standard normal draw;
  (3) building by building: models resampled and one candidate drawn for every building.
Reported: how often the 5th-95th range held the true total, and its half-width.
"""
from rev_core import *
import warnings; warnings.filterwarnings("ignore")
for prod in ("resstock", "comstock"):
    for name in ("DC", "Philadelphia"):
        d = place(prod, name); sp = spreads(prod); wt = WT[prod]; kn = SC[prod]["parcel record"]
        for N in (40, 100, 300):
            cov = np.zeros(3); hw = [[], [], []]; err = []; REP = 60
            for t in range(REP):
                r = np.random.default_rng(t); z = r.random(len(d)) < .5; a = d[z].reset_index(drop=True); b = d[~z].reset_index(drop=True)
                S = sum(np.float32(wt[k]) * dist(a, b, k, sp) for k in kn) + np.float32(0)
                w = b.weight.to_numpy(float); P, _ = match(S, w); cnt = r.multinomial(N, a.weight.to_numpy(float) / a.weight.sum())
                yb = b[E].to_numpy(float); ya = a[E].to_numpy(float)
                V = (yb / b.floor_area.to_numpy(float))[None] * a.floor_area.to_numpy(float)[:, None] if prod == "comstock" else np.broadcast_to(yb, P.shape)
                true = (cnt * ya).sum(); ix = np.repeat(np.arange(len(a)), cnt); x = [[], [], []]
                for _ in range(100):
                    B = r.multinomial(len(b), np.full(len(b), 1 / len(b))); Pb = P * B; s = Pb.sum(1, keepdims=True); Pb = np.where(s > 0, Pb / np.where(s > 0, s, 1), P)
                    m = (Pb * V).sum(1); var = np.maximum((Pb * V ** 2).sum(1) - m ** 2, 0)
                    x[0].append((cnt * m).sum()); x[1].append((cnt * m).sum() + r.normal() * np.sqrt((cnt * var).sum()))
                    j = np.minimum((Pb[ix].cumsum(1) < r.random(N)[:, None]).sum(1), len(b) - 1); x[2].append(V[ix, j].sum())
                for k in range(3):
                    lo, hi = np.quantile(x[k], [.05, .95]); cov[k] += lo <= true <= hi; hw[k].append((hi - lo) / 2 / np.median(x[k]))
                err.append((cnt * (P * V).sum(1)).sum() / true - 1)
            print(f"{prod} {name} N={N}: by group as drafted {100*cov[0]/REP:.0f}% (+-{100*np.median(hw[0]):.1f}%) | by group + per-building part {100*cov[1]/REP:.0f}% (+-{100*np.median(hw[1]):.1f}%) | "
                  f"building by building {100*cov[2]/REP:.0f}% (+-{100*np.median(hw[2]):.1f}%) | typical error of the total {100*np.median(np.abs(err)):.1f}%, mean {100*np.mean(err):+.1f}%", flush=True)
