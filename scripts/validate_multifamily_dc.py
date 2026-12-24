"""Validate multifamily.mode=sampled against real ResStock DC files.

Usage: python scripts/validate_multifamily_dc.py DIR
DIR holds meta.parquet (DC_upgrade0.parquet from the OEDI bucket), ids.txt (one bldg_id per line)
and ts/upgrade=0/state=DC/<id>-0.parquet for each id. See docs/multifamily-unit-model.md.

Needs real ResStock files (run on the owner's machine). Ported unchanged in logic from the methodology-plan branch;
on this trunk the loader refuses any file that is not one full calendar year stamped at interval start or end, and
draw_donors refuses a match_on column the metadata lacks (the source branch skipped it silently). The figures in
docs/multifamily-unit-model.md came from the source branch's run; this trunk has not re-run the script.
"""
import sys
import numpy as np, pandas as pd
from pathlib import Path
from microgrid.community_load.synthetic import loader
from microgrid.community_load.synthetic._types import BuildingSelection
from microgrid.community_load.synthetic.config import MultifamilyConfig, ScenarioConfig, DataConfig
from microgrid.community_load.synthetic.multifamily import draw_donors

D = Path(sys.argv[1])
meta = pd.read_parquet(D/"meta.parquet")
ids = [int(i) for i in (D/"ids.txt").read_text().split()]
chars = meta[meta.bldg_id.isin(ids)].copy(); chars["bldg_id"] = chars.bldg_id.astype(int)
cfg = ScenarioConfig(data=DataConfig(upgrade="0", state="DC"))
dd = {"resstock": D/"ts"}
HT = "Multi-Family with 5+ Units, 1-3 Stories"

def unit(i):
    s = BuildingSelection(i, "mf", "resstock", 1.0)
    return loader.load_and_scale_profile(s, dd, cfg, building_type="").hourly_kwh

# 1. timestamps after the loader
u = unit(ids[0]); print("hourly rows", len(u), u.index[0], u.index[-1], "annual kWh", round(u.sum()))

# 2. diversity curve C(N) by pool, from real files
H = {i: unit(i) for i in ids}
rng = np.random.default_rng(0)
for label, mask in [("gas furnace", chars["in.hvac_heating_type_and_fuel"]=="Natural Gas Fuel Furnace"),
                    ("ASHP", chars["in.hvac_heating_type_and_fuel"]=="Electricity ASHP"),
                    ("both", chars.bldg_id.notna())]:
    pool = list(chars.loc[mask,"bldg_id"]); mp = np.mean([H[i].max() for i in pool])
    row = {}
    for n in (2,5,10,24):
        pk = [sum(H[i] for i in rng.choice(pool,n,replace=False)).max() for _ in range(300)]
        row[n] = round(np.mean(pk)/(n*mp),2)
    print(f"C(N) {label:12s} pool={len(pool):3d} mean unit peak={mp:.2f} kW  ", row)

# 3. the real code path: copy vs sampled for 24-unit gas-furnace buildings
sub = chars[(chars["in.geometry_building_type_height"]==HT)&(chars["in.hvac_heating_type_and_fuel"]=="Natural Gas Fuel Furnace")]
anchors = sub[sub["in.geometry_building_number_units_mf"].astype(str)=="24"].bldg_id.tolist()
print("24-unit anchors", anchors)
mf = MultifamilyConfig(mode="sampled", min_pool=30)
out=[]
for a in anchors:
    cp = loader.load_and_scale_profile(BuildingSelection(a,"mf","resstock",24.0), dd, cfg, building_type=HT).hourly_kwh
    for seed in range(5):
        d = draw_donors(a, 24, list(chars.bldg_id), chars, mf, np.random.default_rng(seed))
        sm = loader.load_and_scale_profile(BuildingSelection(a,"mf","resstock",24.0,donor_ids=d.donor_ids), dd, cfg, building_type=HT).hourly_kwh
        out.append((a, seed, d.match_level, len(set(d.donor_ids)), cp.max(), sm.max(), cp.sum(), sm.sum()))
r = pd.DataFrame(out, columns=["anchor","seed","level","distinct","copy_peak","samp_peak","copy_kwh","samp_kwh"])
print(r.round(1).to_string()); 
print("peak ratio copy/sampled mean", round((r.copy_peak/r.samp_peak).mean(),2), "| energy ratio sampled/copy", round((r.samp_kwh/r.copy_kwh).mean(),2))

print("\n=== distribution check: 24-unit building, low-rise gas furnace pool (48 real apartments) ===")
pool = sub.bldg_id.astype(int).tolist()
cp = pd.DataFrame({"peak":[24*H[i].max() for i in pool], "kwh":[24*H[i].sum() for i in pool]})
rng = np.random.default_rng(1); sp=[]
for _ in range(500):
    d = draw_donors(pool[int(rng.integers(len(pool)))], 24, list(chars.bldg_id), chars, mf, rng)
    t = sum(H[i] for i in d.donor_ids); sp.append((t.max(), t.sum(), (t.sum()/8760)/t.max()))
sp = pd.DataFrame(sp, columns=["peak","kwh","load_factor"])
cp["load_factor"] = cp.kwh/8760/cp.peak
f=lambda d: d.describe(percentiles=[.1,.5,.9]).loc[["mean","10%","50%","90%"]].round(2)
print("COPY   (48 anchors x 24)\n", f(cp).to_string()); print("SAMPLED (500 buildings)\n", f(sp).to_string())
print("mean peak copy/sampled", round(cp.peak.mean()/sp.peak.mean(),2), "| mean energy sampled/copy", round(sp.kwh.mean()/cp.kwh.mean(),3),
      "| peak spread (p90/p10) copy", round(cp.peak.quantile(.9)/cp.peak.quantile(.1),2), "sampled", round(sp.peak.quantile(.9)/sp.peak.quantile(.1),2))
