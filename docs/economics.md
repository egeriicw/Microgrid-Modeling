# Economics and battery dispatch

`microgrid.economics` turns a net-load series into a bill and a DER investment into cash flows;
`microgrid.dispatch` finds a bill-minimising battery schedule. **Every rate and cost is an input; the package ships no
real tariff, cost, or incentive figure.** Take rates from the customer's actual schedule and costs from quotes. Numbers
in tests and in `scripts/demo_chain_dc.py` are illustrative only.

## Units and time stamps
- A load series is indexed by naive local-standard time stamps at the **start** of each interval (the convention of
  the load engine). Each value is the **average kW** over the interval; negative means export.
- The interval length (dt, hours) is read from the index: 1 h, 30 min, 15 min, or any step that divides an hour.
  Energy = kW x dt. Demand is the interval value itself, so a 15-minute series bills 15-minute demand and an hourly
  series bills hourly demand (which understates a 15-minute peak).
- The load engine's `kwh_15min` is kWh **per 15 minutes**: convert with `kw_from_interval_kwh(series)` (divides by
  the step read from the stamps, here 0.25 h) before billing or dispatch. `hourly_kwh` is kWh per hour, which already
  equals average kW.
- Known gap outside this package: `LoadResult.annual_kwh` (`src/microgrid/core/types.py`) sums `profile_kw` as if
  hourly, so it is wrong for a 15-minute profile.
- Refused with a clear message: non-numeric values (strings, booleans), empty series, NaN or infinite values, time-zone-aware stamps, unsorted or duplicated
  stamps, irregular steps, steps that do not divide an hour, stamps not aligned to the step.

## Bills (`compute_bill(net_kw, tariff)`)
`Tariff(energy_rate, demand_rate, fixed_monthly, export_rate, tou)`; all charges must be finite and non-negative.
- Energy: each interval's import kWh pays its rate (first matching `TouPeriod` wins; periods select clock hours 0-23
  of the interval start, optional months, optional weekdays only; hours and months must be whole numbers in range and
  the weekday flag a boolean). Windows may wrap midnight, e.g. hours
  `(22, 23, 0, 1)`. Holidays are not modelled. Because stamps are standard time, a utility window defined in
  daylight-saving clock time is one hour off in summer unless the caller shifts it.
- Export: credited at `export_rate`, or at the interval's own retail rate if `export_rate` is None. This is net
  *billing*, not monthly net metering with banked credits.
- Demand: `demand_rate` x the highest interval-average import kW in each calendar month (year and month of the start
  stamp; leap days fall in February; the same month in two years is two bills). Exports never create demand.
- Fixed: `fixed_monthly` for every month present. A partial month still pays the full fixed charge and its demand is
  computed on the data present; such months are listed in `Bill.partial_months`.

## Cash flows (`evaluate_der`)
`Costs` and `Finance` with `evaluate_der(base_kw, net_kw, der_results, tariff, costs, finance)` give capex, the
year-1 saving (bill before minus after), and NPV, IRR and payback over `years`.

Inputs are checked:
- `base_kw` and `net_kw` share one index covering one full year, meaning **any 12 complete consecutive months**
  (not necessarily January to December).
- At least one DER result; `net_kw` must equal `base_kw` plus the results' `net_kw` to 1e-6 kW.
- Each result names its kind in `metadata["kind"]`: `"pv"` (needs `installed_kw_dc`) or `"battery"` (needs `kwh` and
  `kw`). Any other kind, or a missing size key, is an error, never a zero cost.

Conventions:
- Capex (less any upfront incentive, floored at 0) sits in year 0, undiscounted.
- Year t = S x (1 + tariff escalation)^(t-1) x (1 - degradation)^(t-1) - O&M x (1 + O&M escalation)^(t-1), with S
  the year-1 saving: year 1 is neither escalated nor degraded. Degradation scales the saving whatever its sign.
- Year t is discounted by (1 + discount rate)^t.
- Payback is simple (undiscounted), interpolated within the year of the last turn from negative to non-negative
  cumulative cash flow; None if it ends negative or never gains anything. 0.0 means no net outlay. There is no
  discounted payback. IRR is found by bisection on [-99 %, 1000 %]; with several sign changes it returns one root.
- `Evaluation.perfect_foresight` is True when any result came from the optimal battery (savings are an upper bound).
- One representative year is repeated; replacements, tax credits, financing and tariff changes are not modelled.

## Optimal battery dispatch (`solve_battery`, `OptimalBattery`, `optimal_battery`)
A linear programme (SciPy's HiGHS solver) minimises energy cost plus monthly demand charges subject to power limits,
state-of-charge dynamics and round-trip efficiency (split as its square root on charge and on discharge). The state of
charge starts at `initial_soc_fraction x kwh` and must end at least there. `optimal_battery(kw, kwh, tariff, index)`
builds the model from a `Tariff`; its objective equals `compute_bill(...).energy + .demand` of the dispatched net load
(checked in the tests to 1e-7 relative).

**It has perfect foresight**: the whole year of load and prices is known in advance, so the result is an **upper
bound** on what the battery can save; a real controller working from forecasts does worse. Every `BatteryDispatch`
carries `perfect_foresight=True` and a `caveat`; `OptimalBattery` results carry the same in their metadata, and
`evaluate_der` adds a note.

Other limits:
- Export prices above the import price in any interval are refused (the bill is then not convex and cannot be
  written as this LP).
- Simultaneous charge and discharge is not forbidden in the bill-minimising solve. It never lowers the bill, but it
  can tie with the optimum where wasting energy is free (a zero import price, or surplus at a zero export price).
  When that happens a second solve picks, among schedules within 1e-7 (relative) of the minimum bill, the one with
  least charge plus discharge; this removes the simultaneous use, so the returned `charge_kw`, `discharge_kw` and net
  `battery_kw` can be followed by a real battery and replay `soc_kwh`. No cycling penalty enters the bill. If any
  simultaneous use remained, the solve would raise. Normal runs (no tie) do not pay for the second solve.
- **In a `Study`, the optimal battery is refused beside any other DER that changes the net load** (for example PV),
  because it would be dispatched against the gross load and its bill would not be the minimum. Run it alone, or
  pass it the net load directly via `solve_battery`.
- The battery may export; no export limit, degradation, cycle cost or ramp limit is modelled.
- Zero power or zero energy returns an all-zero dispatch without calling the solver (bill equals the no-battery bill
  exactly). Solver failure raises `RuntimeError`; there is no fallback.
- Size limit: at most 35,136 intervals (one leap year at 15 minutes). Measured in the cloud container (4 cores):
  a full hourly year (8,760) solves in about 1.1 s with about 230 MB peak process memory; a full 15-minute year
  (35,040 to 35,136) in about 10 to 11 s with about 450 MB.

## Shipped defaults that change results (assumptions, not facts)
These defaults are placeholders carried over from the earlier branch; none is sourced. Set them explicitly.
- `Finance.degradation = 0.005` (0.5 % a year loss of the saving) and `Finance.years = 25`.
- `round_trip_efficiency = 0.90` and `initial_soc_fraction = 0.5` for the battery dispatch.
