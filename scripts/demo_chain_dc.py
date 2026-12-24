"""End-to-end demo on real DC data: sampled multifamily building -> rooftop PV -> battery -> bill -> cash flow.

Usage: python scripts/demo_chain_dc.py DIR WEATHER_CSV
DIR as for validate_multifamily_dc.py. TARIFF AND COSTS BELOW ARE ILLUSTRATIVE PLACEHOLDERS, not DC rates or quotes.
"""
import sys
from pathlib import Path

import numpy as np
import pandas as pd

from microgrid.community_load.synthetic import loader
from microgrid.community_load.synthetic._types import BuildingSelection
from microgrid.community_load.synthetic.config import DataConfig, MultifamilyConfig, ScenarioConfig
from microgrid.community_load.synthetic.multifamily import draw_donors
from microgrid.core.types import LoadResult
from microgrid.der.battery import Battery
from microgrid.der.placement import Placement
from microgrid.der.rooftop_pv import RooftopPV
from microgrid.der.weather import read_amy_weather
import time

from microgrid.economics import Costs, Finance, Tariff, TouPeriod, evaluate_der, optimal_battery
from microgrid.geo.types import Neighborhood, Structure, UseClass
from microgrid.study import Study

D = Path(sys.argv[1])
HT = "Multi-Family with 5+ Units, 1-3 Stories"
meta = pd.read_parquet(D / "meta.parquet")
ids = [int(i) for i in (D / "ids.txt").read_text().split()]
chars = meta[meta.bldg_id.isin(ids)].copy(); chars["bldg_id"] = chars.bldg_id.astype(int)
cfg = ScenarioConfig(data=DataConfig(upgrade="0", state="DC"))
anchor = int(chars[chars["in.geometry_building_number_units_mf"].astype(str) == "24"].bldg_id.iloc[0])
d = draw_donors(anchor, 24, list(chars.bldg_id), chars, MultifamilyConfig(mode="sampled", min_pool=30), np.random.default_rng(0))
sel = BuildingSelection(anchor, "mf", "resstock", 24.0, donor_ids=d.donor_ids)
load_kw = loader.load_and_scale_profile(sel, {"resstock": D / "ts"}, cfg, building_type=HT).hourly_kwh
print(f"24-unit building: peak {load_kw.max():.0f} kW, {load_kw.sum()/1000:.0f} MWh/yr, match level {d.match_level}")


class Src:
    def profile(self, n):
        return LoadResult(load_kw, "sampled-resstock")


n = Neighborhood("demo", ((-77.04, 38.89), (-77.02, 38.89), (-77.02, 38.91)),
                 (Structure("B1", UseClass.RESIDENTIAL_MF, 600.0, (-77.03, 38.9), stories=3, units=24),))
pv = RooftopPV([Placement("pv", structure_id="B1")], read_amy_weather(sys.argv[2]))
pl = [Placement("battery", structure_id="B1", kw=30, kwh=90)]
tariff = Tariff(energy_rate=0.12, demand_rate=10.0, fixed_monthly=20.0, export_rate=0.06,
                tou=(TouPeriod(0.20, hours=(16, 17, 18, 19, 20), weekdays_only=True),))      # ILLUSTRATIVE
costs = Costs(pv_per_kw_dc=2500, battery_per_kwh=600, battery_per_kw=200, om_per_year=500)   # ILLUSTRATIVE
fin = Finance(discount_rate=0.06, years=25)
for label, bat in [("placeholder rule", Battery(pl)), ("LP dispatch (perfect foresight)", None)]:
    t0 = time.time()
    if bat is None:
        bat = optimal_battery(pl, tariff, load_kw.index)
    res = Study(n, Src(), [pv, bat]).run()
    pvm, bm = res.der[0].metadata, res.der[1].metadata
    ev = evaluate_der(load_kw, res.net_load_kw, res.der, tariff, costs, fin)
    print(f"[{label}] solved in {time.time()-t0:.1f}s: peak {load_kw.max():.0f} -> after PV {bm['peak_before_kw']:.0f} -> {res.net_peak_kw:.0f} kW; "
          f"year-1 savings ${ev.annual_savings_year1:,.0f}; NPV ${ev.npv:,.0f}")
print(f"PV {pvm['installed_kw_dc']:.0f} kW-DC -> {pvm['annual_kwh']/1000:.0f} MWh/yr; bill ${ev.bill_before:,.0f} -> ${ev.bill_after:,.0f} (LP case); capex ${ev.capex:,.0f}  [illustrative inputs]")
raise SystemExit(0)
