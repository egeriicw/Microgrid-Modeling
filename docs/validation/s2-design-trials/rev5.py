"""Revision trial 5 (review findings H1, H4, L5, and the 30-model limit): arithmetic, no matching.

A. Calibration as section 9.2 now defines it, as a small reference function, with the worked examples of the design
   and a check that the result closes on every held value and does not depend on the order of buildings or of inputs.
   Made-up numbers only. This is a trial script, not product code.
B. Vacancy: what the rule of 8.3 does to totals, and the share an empty home uses, per place and per fuel.
C. Building uses with fewer than 30 models, per place.
"""
import random
from itertools import permutations
from rev_core import *

class Refused(Exception): pass

def calibrate(buildings, counts=None, totals=None):
    """buildings: list of dicts {id, use, sector, n (homes or 1), E {fuel: modelled}, U {fuel: uploaded}}.
    counts: {use: known count}. totals: {(fuel, 'community' | sector): known total}.
    Returns per building the count factor a and the final figure per fuel, and the factors. All factors are worked
    out from the whole set of held values at once, so the order in which they were given cannot matter."""
    counts = counts or {}; totals = totals or {}
    # step 1: uploads stand. a building with any upload stands for itself (a = 1)
    a = {}
    for c, N in sorted(counts.items()):
        bs = [b for b in buildings if b["use"] == c]; M = sum(b["n"] for b in bs); MU = sum(b["n"] for b in bs if b["U"])
        if M == 0: raise Refused(f"count for {c}: no building of this use in the community")
        if N < MU: raise Refused(f"count for {c}: {N} is below the {MU} that have uploaded data")
        if M == MU:
            if N != M: raise Refused(f"count for {c}: every one has uploaded data, so {N} cannot be met ({M} present)")
            a[c] = 1.0
        else: a[c] = (N - MU) / (M - MU)
    af = lambda b: 1.0 if b["U"] else a.get(b["use"], 1.0)
    k = {}
    for fuel in sorted({f for f, _ in totals}):
        sectors = sorted({b["sector"] for b in buildings}); given = {s: totals[fuel, s] for s in sectors if (fuel, s) in totals}
        if (fuel, "community") in totals:
            T = totals[fuel, "community"]
            if len(given) == len(sectors):
                if abs(sum(given.values()) - T) > 0.005 * T: raise Refused(f"{fuel}: sector totals add up to {sum(given.values()):g}, community total is {T:g}")
            elif not given: given = {"community": T}
            elif len(given) == len(sectors) - 1: given[[s for s in sectors if s not in given][0]] = T - sum(given.values())
            else: raise Refused(f"{fuel}: cannot share out the community total")
        for s, T in given.items():
            bs = [b for b in buildings if s == "community" or b["sector"] == s]
            up = sum(b["U"][fuel] for b in bs if fuel in b["U"]); rest = sum(af(b) * b["E"][fuel] for b in bs if fuel not in b["U"])
            if (rest > 0 and T - up <= 0) or (rest == 0 and abs(T - up) > 0.005 * T): raise Refused(f"{fuel} {s}: uploads add up to {up:g}, known total is {T:g}")
            k[fuel, s] = (T - up) / rest if rest else 1.0
    out = {}
    for b in buildings:
        out[b["id"]] = {}
        for fuel, e in b["E"].items():
            kk = k.get((fuel, b["sector"]), k.get((fuel, "community"), 1.0))
            out[b["id"]][fuel] = b["U"][fuel] if fuel in b["U"] else af(b) * kk * e
    return out, a, k

def tot(out, bs, fuel, sector=None): return sum(out[b["id"]][fuel] for b in bs if sector is None or b["sector"] == sector)

print("## A. calibration: worked examples (made-up numbers)")
# 1 counts with uploads: 100 shops modelled, 20 with uploads, 120 known
B = [dict(id=i, use="retail", sector="com", n=1, E={"el": 50.0}, U={"el": 60.0} if i < 20 else {}) for i in range(100)]
out, a, k = calibrate(B, counts={"retail": 120}); stands = sum(1.0 if b["U"] else a["retail"] for b in B)
print(f"1. 100 modelled, 20 with uploads, known count 120: a = (120-20)/(100-20) = {a['retail']:.4f}; buildings stood for = {stands:g}. The first draft's 120/100 = 1.2 gave {20+80*1.2:g}")
# 2 energy with uploads
out, a, k = calibrate(B, totals={("el", "community"): 5000.0})
print(f"2. same community, no count, known electricity 5,000: uploads 20 x 60 = 1,200; others 80 x 50 = 4,000; k = (5,000-1,200)/4,000 = {k['el','community']:.4f}; total after = {tot(out,B,'el'):g}")
# 3 both
out, a, k = calibrate(B, counts={"retail": 120}, totals={("el", "community"): 5000.0})
print(f"3. count 120 and electricity 5,000 together: a = {a['retail']:.4f}, others = 80 x 1.25 x 50 = 5,000, k = (5,000-1,200)/5,000 = {k['el','community']:.4f}; total after = {tot(out,B,'el'):g}; buildings = {sum(1.0 if b['U'] else a['retail'] for b in B):g}")
# 4 uploads exceed
for T_ in (1000.0, 1200.0):
    try: calibrate(B, totals={("el", "community"): T_}); print("4. not refused?!")
    except Refused as e: print(f"4. known total {T_:g} with uploads of 1,200 and 80 buildings without: refused: {e}")
out, a, k = calibrate(B, totals={("el", "community"): 1300.0}); print(f"4b. known total 1,300: k = (1,300-1,200)/4,000 = {k['el','community']:.3f}: defined, but below 0.5, so the limit of 9.3 stops it")
# 5 two sectors, community + sector totals, two fuels
random.seed(1)
C = [dict(id=f"h{i}", use="rowhouse", sector="res", n=1, E={"el": random.uniform(5, 12), "gas": random.uniform(0, 30)}, U={"el": 9.0} if i % 10 == 0 else {}) for i in range(300)] + \
    [dict(id=f"s{i}", use="retail", sector="com", n=1, E={"el": random.uniform(20, 200), "gas": random.uniform(0, 80)}, U={"el": 100.0, "gas": 10.0} if i < 3 else {}) for i in range(40)]
K = {("el", "community"): 6500.0, ("el", "res"): 2400.0, ("gas", "com"): 1500.0}; N = {"rowhouse": 330}
out, a, k = calibrate(C, N, K)
print(f"5. 300 rowhouses + 40 shops; known: 330 rowhouses, electricity 6,500 for all and 2,400 for homes (so 4,100 for shops), gas 1,500 for shops:")
print(f"   a = {a}; k = { {x: round(v, 4) for x, v in k.items()} }")
print(f"   after: electricity all {tot(out,C,'el'):.6f}, homes {tot(out,C,'el','res'):.6f}, shops {tot(out,C,'el','com'):.6f}; gas shops {tot(out,C,'gas','com'):.6f}; homes stood for {sum(1.0 if b['U'] else a['rowhouse'] for b in C if b['sector']=='res'):.6f}; uploads unchanged: {all(out[b['id']][f]==u for b in C for f,u in b['U'].items())}")
# 6 order independence: buildings shuffled, inputs given in every order
ref = out; ok = True
for trial in range(50):
    C2 = C[:]; random.shuffle(C2)
    for perm in permutations(list(K.items())):
        o2, a2, k2 = calibrate(C2, dict(reversed(list(N.items()))), dict(perm))
        ok &= all(abs(o2[i][f] - ref[i][f]) <= 1e-9 * max(1, abs(ref[i][f])) for i in ref for f in ref[i])
print(f"6. 50 shuffles of the buildings x every order of the three totals: every building's figures the same to 9 digits: {ok}")
try: calibrate(C, N, {**K, ("el", "com"): 5000.0})
except Refused as e: print(f"7. community total and both sector totals that disagree: refused: {e}")

print("\n## B. vacancy by place and fuel: share empty; an empty home's use as a share of a lived-in one; stage 1 total; lived-in x factor; lived-in with no factor")
for name, (st, ct) in PLACES.items():
    d = raw("resstock", st, ct); v = (d.tenure == "vacant").to_numpy(); w = d.weight.to_numpy(float); V = w[v].sum() / w.sum(); o = [f"{name}: empty {100*V:.1f}%"]
    for nm, c in (("electricity", E), ("gas", G), ("all fuels", A)):
        y = d[c].to_numpy(float); mv, ml = np.average(y[v], weights=w[v]), np.average(y[~v], weights=w[~v]); t = (w * y).sum()
        o.append(f"{nm}: share {mv/ml:.2f}, stage 1 {t/1e9:.3f} TWh, rule {w.sum()*ml*(1-V*(1-mv/ml))/1e9:.3f}, no factor {100*(w.sum()*ml/t-1):+.1f}%, factor {1-V*(1-mv/ml):.3f}, factor with electricity's share {1-V*(1-(np.average(d[E].to_numpy(float)[v],weights=w[v])/np.average(d[E].to_numpy(float)[~v],weights=w[~v]))):.3f}")
    print(" | ".join(o))
print("\n## C. building uses with fewer than 30 models")
for name in PLACES:
    for prod in ("comstock", "resstock"):
        m = place(prod, name).building_use.value_counts(); print(name, prod, "uses:", len(m), "with fewer than 30 models:", m[m < 30].to_dict())
