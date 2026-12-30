"""Third-draft trial 5 (second review, finding N4): calibration as section 9.2 of the third draft defines it.

A small reference function and the worked examples of the design. Made-up numbers only; no data is read.
This replaces the function in rev5.py, which the second review found to disagree with the text in one case and to
leave others undefined. A trial script, not product code. Run:  uv run python docs/validation/s2-design-trials/r2_5.py
"""
import random
from itertools import permutations
LIM = (0.5, 2.0); TOL = 0.005
class Refused(Exception): pass

def calibrate(buildings, counts=None, totals=None, ratio=None, insist=(), half_range=0.05):
    """buildings: dicts {id, use, sector ('res' | 'com'), n (homes, empty ones included, or 1), E {fuel: modelled}, U {fuel: uploaded}}.
    counts: {use: known count}. totals: {(fuel, 'community' | sector): known total}. ratio: {(fuel, sector): state sales / model}.
    insist: held values the user applies although their factor is outside the limits: ('count', use) or ('total', fuel, scope).
    half_range: stands in for the model's own 5th-95th range of a total (here plus or minus 5% of its modelled part).
    Order, always the same and worked out afresh from all held values: (1) counts, (2) which totals apply, (3) energy,
    (4) limits and the range test, both against the model AFTER the count factor. Returns figures, factors and notes."""
    counts = counts or {}; totals = totals or {}; ratio = ratio or {}; notes = []; a = {}
    for c, N in sorted(counts.items()):                                                    # (1) counts
        bs = [b for b in buildings if b["use"] == c]; M = sum(b["n"] for b in bs); MU = sum(b["n"] for b in bs if b["U"])
        if N < 0: raise Refused(f"count for {c}: {N} is negative")
        if M == 0: raise Refused(f"count for {c}: no building of this use in the community")
        if N < MU: raise Refused(f"count for {c}: {N:g} is below the {MU:g} that have uploaded data")
        if M == MU:
            if N != M: raise Refused(f"count for {c}: every one has uploaded data, so {N:g} cannot be met ({M:g} present)")
            continue
        x = (N - MU) / (M - MU)
        if not LIM[0] <= x <= LIM[1] and ("count", c) not in insist:
            notes.append(f"count for {c}: factor {x:.3g} is outside {LIM[0]} to {LIM[1]}; NOT APPLIED (the other held values still are)"); continue
        a[c] = x
    af = lambda b: 1.0 if b["U"] else a.get(b["use"], 1.0)
    present = sorted({b["sector"] for b in buildings}); k = {}; fixed = {}
    for fuel in sorted({f for f, _ in totals} | {f for f, _ in ratio}):
        for f, s in totals:                                                                # (2) which totals apply
            if f == fuel and s != "community" and s not in present: raise Refused(f"{fuel} {s}: a total was given for a sector with no building in the community")
        given = {s: totals[fuel, s] for s in present if (fuel, s) in totals}
        if (fuel, "community") in totals:
            T = totals[fuel, "community"]
            if len(given) == len(present):
                if abs(sum(given.values()) - T) > TOL * T: raise Refused(f"{fuel}: the sector totals add up to {sum(given.values()):g}, the community total is {T:g}")
                if sum(given.values()) != T: notes.append(f"{fuel}: sector totals ({sum(given.values()):g}) and community total ({T:g}) agree within 0.5%; the result closes on the SECTOR totals")
            elif not given: given = {"community": T}
            else:
                s = [s for s in present if s not in given][0]; given[s] = T - sum(given.values()); notes.append(f"{fuel}: {s} total taken as the difference, {given[s]:g}")
        for (f, s), rho in sorted(ratio.items()):                                          # the state-sales switch is a ratio, not a total
            if f != fuel: continue
            if s in given or "community" in given: notes.append(f"{fuel} {s}: your own total is used; the state-wide ratio {rho} is set aside")
            else: fixed[fuel, s] = rho; notes.append(f"{fuel} {s}: state-wide ratio {rho} applied to every building without uploaded {fuel} data; the total keeps its range")
        for s, T in sorted(given.items()):                                                 # (3) energy
            bs = [b for b in buildings if s == "community" or b["sector"] == s]
            up = sum(b["U"][fuel] for b in bs if fuel in b["U"]); rest = sum(af(b) * b["E"].get(fuel, 0.0) for b in bs if fuel not in b["U"])
            if T < 0: raise Refused(f"{fuel} {s}: a negative total")
            if rest == 0:                                                                  # nothing to scale: no factor exists
                if abs(T - up) > TOL * max(T, up): raise Refused(f"{fuel} {s}: there is nothing to scale. No building in this set without uploaded data is modelled with {fuel}; uploads add up to {up:g}, your total is {T:g}")
                notes.append(f"{fuel} {s}: every figure is uploaded data; they add up to {up:g}, your total is {T:g}; nothing to scale")
                continue
            if T - up <= 0: raise Refused(f"{fuel} {s}: uploads add up to {up:g}, the known total is {T:g}; nothing positive is left for the {sum(1 for b in bs if fuel not in b['U'])} buildings without uploads")
            x = (T - up) / rest; adj = up + rest                                           # (4) limits and range test, after counts
            if not LIM[0] <= x <= LIM[1] and ("total", fuel, s) not in insist:
                notes.append(f"{fuel} {s}: factor {x:.3g} is outside {LIM[0]} to {LIM[1]}; NOT APPLIED (counts and other totals still are)"); continue
            k[fuel, s] = x
            notes.append(f"{fuel} {s}: k = {x:.4g}; your total is {'inside' if abs(T - adj) <= half_range * rest else 'OUTSIDE'} the model's range after counts ({adj:g} modelled)")
            for c in sorted({b["use"] for b in bs if not b["U"] and b["use"] in a}):
                if not LIM[0] <= a[c] * x <= LIM[1]: notes.append(f"{fuel} {s}: WARNING, count and energy factors together multiply the energy of each {c} by {a[c]*x:.3g}")
    out = {}
    for b in buildings:
        out[b["id"]] = {}
        for fuel, e in b["E"].items():
            kk = k.get((fuel, b["sector"]), k.get((fuel, "community"), fixed.get((fuel, b["sector"]), 1.0)))
            out[b["id"]][fuel] = b["U"][fuel] if fuel in b["U"] else af(b) * kk * e
    return out, a, k, notes

def tot(out, bs, fuel, sector=None): return sum(out[b["id"]].get(fuel, 0.0) for b in bs if sector is None or b["sector"] == sector)
def stood(bs, a, use): return sum(b["n"] * (1.0 if b["U"] else a.get(use, 1.0)) for b in bs if b["use"] == use)
def show(n, title, bs, fuels=("el",), **kw):
    try:
        out, a, k, notes = calibrate(bs, **kw)
        print(f"{n}. {title}\n   a = { {c: round(v, 4) for c, v in a.items()} }; k = { {x: round(v, 4) for x, v in k.items()} }; totals after: " + ", ".join(f"{f} {tot(out, bs, f):.6g}" for f in fuels)
              + (f"; counts after: " + ", ".join(f"{c} {stood(bs, a, c):g}" for c in kw.get('counts', {})) if kw.get("counts") else "") + f"; uploads unchanged: {all(out[b['id']][f] == u for b in bs for f, u in b['U'].items())}")
        for m in notes: print("   -", m)
        return out, a, k
    except Refused as e: print(f"{n}. {title}\n   REFUSED: {e}")

shop = lambda i, up=None, gas=5.0: dict(id=f"s{i}", use="retail", sector="com", n=1, E={"el": 50.0, "gas": gas}, U=dict(up or {}))
home = lambda i, up=None, el=10.0, gas=0.0: dict(id=f"h{i}", use="rowhouse", sector="res", n=1, E={"el": el, "gas": gas}, U=dict(up or {}))
B = [shop(i, {"el": 60.0} if i < 20 else None) for i in range(100)]
show(1, "Counts with uploads: 100 shops modelled, 20 with uploads, 120 known", B, counts={"retail": 120})
show(2, "Energy with uploads: the same shops, known electricity 5,000", B, totals={("el", "community"): 5000.0})
show(3, "Both together", B, counts={"retail": 120}, totals={("el", "community"): 5000.0})
show("4a", "Uploads above the total: known 1,000, uploads 1,200", B, totals={("el", "community"): 1000.0})
show("4b", "Known 1,300: defined, stopped by the limit", B, totals={("el", "community"): 1300.0})
random.seed(1)
C = [dict(id=f"h{i}", use="rowhouse", sector="res", n=1, E={"el": random.uniform(5, 12), "gas": random.uniform(0, 30)}, U={"el": 9.0} if i % 10 == 0 else {}) for i in range(300)] + \
    [dict(id=f"s{i}", use="retail", sector="com", n=1, E={"el": random.uniform(20, 200), "gas": random.uniform(0, 80)}, U={"el": 100.0, "gas": 10.0} if i < 3 else {}) for i in range(40)]
K = {("el", "community"): 6500.0, ("el", "res"): 2400.0, ("gas", "com"): 1500.0}; N = {"rowhouse": 330}
ref, a, k = show(5, "Two sectors, two fuels: 300 rowhouses (30 uploads) + 40 shops (3 uploads); 330 rowhouses; electricity 6,500 community and 2,400 homes; gas 1,500 shops", C, fuels=("el", "gas"), counts=N, totals=K)
print(f"   electricity homes {tot(ref, C, 'el', 'res'):.6f}, shops {tot(ref, C, 'el', 'com'):.6f}; gas shops {tot(ref, C, 'gas', 'com'):.6f}")
ok = True
for trial in range(50):
    C2 = C[:]; random.shuffle(C2)
    for perm in permutations(list(K.items())):
        o2 = calibrate(C2, dict(reversed(list(N.items()))), dict(perm))[0]; ok &= all(abs(o2[i][f] - ref[i][f]) <= 1e-9 * max(1, abs(ref[i][f])) for i in ref for f in ref[i])
print(f"6. Order: 50 shuffles of the buildings x every order of the three totals (300 runs): every building's figures the same to 9 digits: {ok}")
show(7, "Totals that disagree: example 5 plus shops' electricity 5,000", C, counts=N, totals={**K, ("el", "com"): 5000.0})
print("\n-- cases added after the second review --")
G = [shop(i, {"gas": 7.0} if i < 20 else None) for i in range(100)]
show(8, "An upload for gas only, with a count: 20 shops with gas uploads, 120 known, electricity 5,000. An uploaded building counts as itself; its electricity is still scaled", G, fuels=("el", "gas"), counts={"retail": 120}, totals={("el", "community"): 5000.0})
R = [home(i) for i in range(100)]; S = [shop(i, {"el": 60.0}) for i in range(20)]
show(9, "A sector that is all uploads: homes 1,000 known, community 2,200, all 20 shops uploaded (1,200)", R + S, totals={("el", "community"): 2200.0, ("el", "res"): 1000.0})
show("9b", "The same, community 2,300: the shops' share (1,300) cannot be met, their uploads say 1,200", R + S, totals={("el", "community"): 2300.0, ("el", "res"): 1000.0})
show(10, "Nothing to scale: gas total 500 for homes none of which is modelled with gas", R, fuels=("el", "gas"), totals={("gas", "res"): 500.0})
show(11, "A community total with one sector absent: community 1,300, homes 1,000, no shops in the community", R, totals={("el", "community"): 1300.0, ("el", "res"): 1000.0})
S40 = [shop(i, {"el": 60.0} if i < 20 else None) for i in range(40)]
show("12a", "A count equal to the uploads: 20 of 40 shops uploaded, 20 known, shops' electricity 1,500", S40, counts={"retail": 20}, totals={("el", "com"): 1500.0})
show("12b", "The same, the user insists on the count: the other 20 count for nothing; no division by zero", S40, counts={"retail": 20}, totals={("el", "com"): 1500.0}, insist={("count", "retail")})
show(13, "The range test comes after counts: 100 shops (5,200 modelled), 120 known (6,200 after counts), total 6,200", B, counts={"retail": 120}, totals={("el", "community"): 6200.0})
H = [home(i, {"el": 12.0} if i < 30 else None) for i in range(100)]
show(14, "The state-sales switch with uploads: 100 homes at 10, 30 uploads of 12, ratio 0.88: 360 + 0.88 x 700", H, ratio={("el", "res"): 0.88})
show(15, "The switch on and the user's own total for homes (900)", H, ratio={("el", "res"): 0.88}, totals={("el", "res"): 900.0})
V = [home(i, el=8.0 * (1 - 0.10 * (1 - 0.30))) for i in range(100)]
print("16. Occupied or all homes. 100 homes, 10% empty, an empty home uses 30%: lived-in model 8.0, times the vacancy factor 0.93 = 7.44 each; true total 90 x 8 + 10 x 2.4 = 744")
show("16a", "The user enters 90, meaning occupied homes, as the count of homes: energy is lowered twice", V, counts={"rowhouse": 90})
show("16b", "Entered as households: 90 / (1 - 0.10) = 100 homes", V, counts={"rowhouse": 90 / (1 - 0.10)})
show(17, "One factor outside the limits: example 5 with electricity for the community 20,000. Counts and gas are still applied", C, fuels=("el", "gas"), counts=N, totals={("el", "community"): 20000.0, ("gas", "com"): 1500.0})
show(18, "Two factors inside the limits that multiply beyond them: 100 shops, 190 known, electricity 3.61 times the model", [shop(i) for i in range(100)], counts={"retail": 190}, totals={("el", "community"): 5000.0 * 3.61})
show(19, "Totals that agree within 0.5% but not exactly: homes 1,000, shops 1,005, community 2,000", R + [shop(i) for i in range(20)], totals={("el", "community"): 2000.0, ("el", "res"): 1000.0, ("el", "com"): 1005.0})
show(20, "A known total of zero", R, totals={("el", "res"): 0.0})
