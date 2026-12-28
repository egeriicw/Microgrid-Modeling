"""Revision trial 1: the main accuracy table again, five-state spread, 20 candidates, average of five seeds.

For electricity, gas and all fuels: the error of the DRAWN model and of the EXPECTED VALUE (the figure the design shows),
for one building and for totals of 100 picked with equal chance and picked by sample weight (as a real place would be).
Answers review findings H3 (figure shown), M1 (gas), M2 (picked by weight), M5 (one distance rule).
"""
from rev_core import *
import warnings; warnings.filterwarnings("ignore")
pd.set_option("display.width", 300)
for name in ("DC", "Philadelphia"):
    for prod in ("resstock", "comstock"):
        df = place(prod, name); T = Trial(prod, df); q = T.w / T.w.sum()
        print(f"\n## {name} {prod}: {len(df)} models. Columns per fuel: one building typical/9-in-10 (drawn), same (expected value); "
              f"total of 100 equal chance typical/9-in-10 (drawn), (expected); total of 100 by weight typical/9-in-10/signed (drawn), typical/9-in-10 (expected)")
        for sc in SC[prod]:
            kn = T.known(sc); S = T.score(kn); P, c = match(S, T.w); score = np.median((P * np.where(c, S, 0)).sum(1))
            line = [f"{sc:30s} score {score:.3f}"]
            for fn, col in (("elec", E), ("gas", G), ("all", A)):
                y = df[col].to_numpy(float); V = T.val(y, "floor_area" in kn); ex = (P * V).sum(1); pos = y > 0; o = []
                for sd in range(5):
                    r = np.random.default_rng(100 + sd); j = drawn(P, r); de = V[np.arange(T.n), j]
                    e1 = np.abs(de[pos] / y[pos] - 1); x1 = np.abs(ex[pos] / y[pos] - 1)
                    g = groups(y, de, r); gx = groups(y, ex, r); gw = groups(y, de, r, q=q); gwx = groups(y, ex, r, q=q)
                    o.append([np.median(e1), np.quantile(e1, .9), np.median(x1), np.quantile(x1, .9),
                              np.median(np.abs(g)), np.quantile(np.abs(g), .9), np.median(np.abs(gx)), np.quantile(np.abs(gx), .9),
                              np.median(np.abs(gw)), np.quantile(np.abs(gw), .9), np.median(gw), np.median(np.abs(gwx)), np.quantile(np.abs(gwx), .9),
                              ((de > 0) != (y > 0)).mean()])
                m = 100 * np.mean(o, 0)
                line.append(f"{fn}: one {m[0]:.0f}/{m[1]:.0f} exp {m[2]:.0f}/{m[3]:.0f}; T100 {m[4]:.0f}/{m[5]:.0f} exp {m[6]:.0f}/{m[7]:.0f}; "
                            f"by weight {m[8]:.0f}/{m[9]:.0f}/{m[10]:+.0f} exp {m[11]:.0f}/{m[12]:.0f}"
                            + (f"; has-gas wrong {m[13]:.0f}%" if fn == "gas" else ""))
            print(" | ".join(line), flush=True)
