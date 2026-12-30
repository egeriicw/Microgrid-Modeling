"""Revision trial 7 (decision 3): how wide is a building's range, 5th-95th against lowest-to-highest, by what is known.

Electricity, 20 candidates with ties kept, five-state spread. Width is given as the range's two ends relative to the
figure shown (the expected value), at the median building. Also the number of candidates, which grows when little is known.
"""
from rev_core import *
import warnings; warnings.filterwarnings("ignore")
for name in ("DC", "Philadelphia"):
    for prod in ("resstock", "comstock"):
        df = place(prod, name); T = Trial(prod, df); y = df[E].to_numpy(float)
        for sc in ("all details", "parcel record", "use only"):
            kn = T.known(sc); P, c = match(T.score(kn), T.w); V = T.val(y, "floor_area" in kn); ex = (P * V).sum(1); r = []
            for i in range(T.n):
                k = np.flatnonzero(c[i]); v, p = V[i, k], P[i, k]; lo, hi, mn, mx = wq(v, p, .05), wq(v, p, .95), v.min(), v.max()
                r.append([lo / ex[i] - 1, hi / ex[i] - 1, mn / ex[i] - 1, mx / ex[i] - 1, lo <= y[i] <= hi, mn <= y[i] <= mx, len(k)])
            m = np.median(np.array(r, float), 0); a = np.mean(np.array(r, float), 0)
            print(f"{name} {prod} {sc}: candidates (median) {m[6]:.0f} | 5th-95th: {100*m[0]:+.0f}% to {100*m[1]:+.0f}%, holds truth {100*a[4]:.0f}% | lowest-highest: {100*m[2]:+.0f}% to {100*m[3]:+.0f}%, holds truth {100*a[5]:.0f}%", flush=True)
