"""End-to-end demo on real DC data: sampled multifamily building -> LP battery -> bill -> cash flow.

RUN ON THE OWNER'S MACHINE ONLY (needs real ResStock files). NOT RUN IN THE CLOUD; it has never been run on this
branch. It needs, besides the real data:
  * `microgrid.community_load.synthetic.multifamily.draw_donors` and `MultifamilyConfig` (the sampled multifamily
    mode), which are being merged from the methodology branch separately. Until they land, this script fails at import.
  * DIR with `meta.parquet` (ResStock building characteristics), `ids.txt` (candidate bldg_ids) and `ts/` (the
    hourly-or-15-minute ResStock time-series parquet files).

Usage:  uv run python scripts/demo_chain_dc.py DIR

The methodology-branch version also added rooftop PV and a rule-based battery for comparison; those DER models are
not on this branch, so this version runs the LP battery alone.

THE TARIFF AND COSTS BELOW ARE ILLUSTRATIVE PLACEHOLDERS, not DC rates, quotes or incentives: do not quote the dollars.
The battery dispatch has PERFECT FORESIGHT, so its savings are an upper bound on what a real controller achieves.
"""

import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
from microgrid.community_load.synthetic.multifamily import draw_donors  # pending merge

from microgrid.community_load.synthetic import loader
from microgrid.community_load.synthetic._types import BuildingSelection
from microgrid.community_load.synthetic.config import DataConfig, MultifamilyConfig, ScenarioConfig  # pending merge
from microgrid.core.types import LoadResult
from microgrid.economics import Costs, Finance, Tariff, TouPeriod, evaluate_der, optimal_battery
from microgrid.geo.types import Neighborhood, Structure, UseClass
from microgrid.study import Study

D = Path(sys.argv[1])
HT = "Multi-Family with 5+ Units, 1-3 Stories"
meta = pd.read_parquet(D / "meta.parquet")
ids = [int(i) for i in (D / "ids.txt").read_text().split()]
chars = meta[meta.bldg_id.isin(ids)].copy()
chars["bldg_id"] = chars.bldg_id.astype(int)
cfg = ScenarioConfig(data=DataConfig(upgrade="0", state="DC"))
anchor = int(chars[chars["in.geometry_building_number_units_mf"].astype(str) == "24"].bldg_id.iloc[0])
d = draw_donors(
    anchor, 24, list(chars.bldg_id), chars, MultifamilyConfig(mode="sampled", min_pool=30), np.random.default_rng(0)
)
# Signature as on the methodology branch; the merged sampled-multifamily mode may change how donors are passed.
sel = BuildingSelection(anchor, "mf", "resstock", 24.0, donor_ids=d.donor_ids)  # type: ignore[call-arg]
# hourly_kwh is kWh per hour, which equals the hour's average kW: the unit the bill and the LP expect.
load_kw = loader.load_and_scale_profile(sel, {"resstock": D / "ts"}, cfg, building_type=HT).hourly_kwh
print(f"24-unit building: peak {load_kw.max():.0f} kW, {load_kw.sum() / 1000:.0f} MWh/yr, match level {d.match_level}")


class Src:
    def profile(self, n):
        return LoadResult(load_kw, "sampled-resstock")


n = Neighborhood(
    "demo",
    ((-77.04, 38.89), (-77.02, 38.89), (-77.02, 38.91)),
    (Structure("B1", UseClass.RESIDENTIAL_MF, 600.0, (-77.03, 38.9), stories=3, units=24),),
)
tariff = Tariff(  # ILLUSTRATIVE
    energy_rate=0.12,
    demand_rate=10.0,
    fixed_monthly=20.0,
    export_rate=0.06,
    tou=(TouPeriod(0.20, hours=(16, 17, 18, 19, 20), weekdays_only=True),),
)
costs = Costs(pv_per_kw_dc=0.0, battery_per_kwh=600, battery_per_kw=200, om_per_year=500)  # ILLUSTRATIVE
fin = Finance(discount_rate=0.06, years=25)  # ILLUSTRATIVE
t0 = time.time()
bat = optimal_battery(30, 90, tariff, pd.DatetimeIndex(load_kw.index))
res = Study(n, Src(), [bat]).run()
ev = evaluate_der(load_kw, res.net_load_kw, res.der, tariff, costs, fin)
print(
    f"[LP dispatch, perfect foresight] {time.time() - t0:.1f}s: peak {load_kw.max():.0f} -> {res.net_peak_kw:.0f} kW; "
    f"year-1 savings ${ev.annual_savings_year1:,.0f} (upper bound); NPV ${ev.npv:,.0f}  [illustrative inputs]"
)
print(f"bill ${ev.bill_before:,.0f} -> ${ev.bill_after:,.0f}; capex ${ev.capex:,.0f}; notes: {'; '.join(ev.notes)}")
