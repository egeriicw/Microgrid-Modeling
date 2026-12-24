# Economics

`microgrid.economics` turns a net-load profile into a bill and a DER investment into cash flows. **Every rate and cost is an input;
the package ships no real tariff and no cost data.** Take rates from the customer's actual schedule and costs from quotes.

- `Tariff(energy_rate, demand_rate, fixed_monthly, export_rate, tou)`: `compute_bill(net_kw, tariff)` gives monthly energy, demand,
  fixed and total. Hourly: imports pay the hour's rate (first matching `TouPeriod` wins, by hour, month, weekdays); exports are
  credited at `export_rate`, or at the hour's retail rate if none. This is net *billing*, not monthly net metering with banked credits.
  Demand = `demand_rate` x the month's highest hourly net import.
- `Costs` and `Finance` with `evaluate_der(base_kw, net_kw, der_results, tariff, costs, finance)` returns capex (PV `installed_kw_dc`;
  battery `kwh`, `kw`), year-1 savings (bill before minus after), and 25-year NPV, IRR and payback with escalation, degradation,
  O&M and an upfront incentive.

Checked against hand calculations in `tests/test_economics.py`. `scripts/demo_chain_dc.py` runs the whole chain on real DC data
(sampled 24-unit building, 30 kW-DC rooftop PV, 30 kW / 90 kWh battery): the peak goes 74 -> 74 (PV) -> 50 kW (battery). Its tariff and
costs are illustrative placeholders, so the dollar results it prints should not be quoted.

## Limits
- Hourly data understates 15-minute demand peaks, and utilities bill demand on 15- or 30-minute intervals.
- One representative year is repeated. No replacement costs, tax credits, financing, or changing tariffs.
- The battery rule is a placeholder, so savings that depend on dispatch (demand and TOU arbitrage) are only as good as that rule.
- Dispatch optimisation (`microgrid.dispatch`) is still empty.
