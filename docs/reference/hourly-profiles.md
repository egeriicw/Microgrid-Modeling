# Hourly energy profiles, one per modelled building

**What this is for:** the annual tables say how much energy a modelled building uses in a year. These profiles say
**when**: one figure for each of the 8,760 hours of 2018, by fuel and main use.

**Who needs it:** anyone who needs the shape of the load, such as peaks, evenings or cold mornings.

To get the data, see the [runbook](../runbooks/download-hourly-profiles.md). Code: `src/microgrid/profiles/` (what is
kept, reading) and `src/microgrid/datasets/timeseries.py` (fetching, storing). A **model** is one simulated home
(ResStock) or commercial building (ComStock).

## What is kept

All figures are kWh in one hour, for **one model, not multiplied by its weight**: one dwelling unit in ResStock, one
whole building in ComStock.

| Column | Homes | Commercial | Meaning |
|---|---|---|---|
| `hourly_energy.electricity.total` | yes | yes | All electricity used, before solar |
| `hourly_energy.electricity.heating` | yes | yes | Space heating, with heat pump backup, without fans and pumps |
| `hourly_energy.electricity.cooling` | yes | yes | Space cooling, without fans and pumps |
| `hourly_energy.electricity.water_heating` | yes | yes | Water heating (the pump of a solar water heater is in `other_uses`) |
| `hourly_energy.electricity.other_uses` | yes | yes | Everything else: the total minus the three above |
| `hourly_energy.electricity.net` | yes | yes | Total minus solar; can be negative |
| `hourly_energy.electricity.pv` | yes | yes | Solar generation, zero or negative |
| `hourly_energy.natural_gas.total`, `.heating`, `.water_heating`, `.other_uses` | yes | yes | As for electricity |
| `hourly_energy.fuel_oil.total`, `hourly_energy.propane.total` | yes | yes | |
| `hourly_energy.district_heating.total`, `hourly_energy.district_cooling.total` | no | yes | Heat and chilled water bought from a plant that serves many buildings |

The names follow `annual_energy.<fuel>.<end_use>` in the [ontology](./ontology.md) and mean the same. Which NREL
columns make up each one is read from the shipped [mapping profiles](./mapping-profiles.md), so the two cannot drift
apart. `hourly_energy` and `other_uses` are not in the ontology yet.

## What was thrown away

- The **15-minute detail**. Four steps are added into one hour, so a peak shorter than an hour is flattened.
- The **fine end uses** (lighting, plug loads, cooking, fans, refrigeration and so on). They are together in
  `other_uses`; for fuel oil, propane and district energy only the total is kept.
- Everything that is not energy use: emissions, indoor temperatures, weather, schedules.
- The raw files. The manifest keeps each one's address, size and checksum, so any of them
  [can be fetched again](../runbooks/download-hourly-profiles.md#get-one-buildings-raw-file-back).

## The clock

| Question | Answer |
|---|---|
| What does `hour_beginning` mean? | The start of the hour: 00:00 is midnight to 1 a.m. |
| Which clock? | Eastern **Standard** Time all year. It never jumps. |
| In summer? | Add one hour for the time on the wall: 18:00 in July is 7 p.m. to 8 p.m. |
| Which year? | 2018, with 2018's weather and weekdays (1 January was a Monday). 8,760 hours, no leap day. |

**NREL stamps the end of each 15 minutes.** The first stamp of the year is 00:15 and the last is 00:00 on 1 January
2019. The hour that begins at 00:00 is therefore the four values stamped 00:15, 00:30, 00:45 and 01:00. Grouping by
the hour in the stamp instead would shift a quarter of the energy into the next hour.

How this was established, on DC files, because NREL's README files do not say:

- **ResStock:** the outdoor temperature in the files equals NREL's weather file at the stamp (0.0002 °C apart on
  average). Moved by 15 minutes it is 0.17 °C apart. Weather files of this kind are stamped at the end of the hour.
- **ComStock:** outdoor lights that switch at midnight and 6 a.m. first show the change at the stamps 00:15 and 06:15.
- **Standard time:** from March to November those lights switch at the stamps 23:15 and 05:15, so habits follow the
  clocks on the wall while the stamps do not. They go on at the stamp 19:45 on 21 June; sunset in DC is about 19:36
  standard time.

This was checked for DC only. The command accepts only states that lie wholly in the Eastern time zone. For any other
state, someone must first check whether NREL's stamps are in Eastern or in local time.

## How exact the numbers are

`scripts/check_hourly_profiles.py` compares every model with the annual tables. For DC (1,259 homes, 1,662 commercial
buildings), with no allowance beyond the rounding of the published figures:

- the hours add up to the annual figure within 0.15 kWh a year for homes (0.29 for heating, which is two of NREL's
  columns) and 1.42 kWh for commercial buildings, after the ratio described next;
- weighted electricity for all of DC is 2,942,669,054 kWh for homes (annual table 2,942,668,744) and 6,157,578,707 kWh
  for commercial buildings (annual table 6,157,578,968).

**ComStock's gas, oil, propane and district energy are 0.067% higher here than in the annual table.** The ratio is the
same in every model, 1.00067, which is the ratio between two definitions of the Btu. NREL's conversion of the time
series appears to have mixed them. Electricity is not affected. The profiles are kept as published; divide by 1.00066947
to match the annual table.

**Traces of negative use.** Seven DC models dip below zero for a few 15-minute steps: five refrigerators in homes and
two cooling plants. It adds up to less than 0.05 kWh a year in each. An hour of a kept column that comes out negative
is stored as zero, and the manifest notes the model. A file with more than 0.1 kWh a year of it is refused.

## Reading the data

```python
from microgrid.profiles import load_profile, load_profiles

one = load_profile("123", "resstock", "DC", "/path/to/data")
one.data                 # table: a row per hour (indexed by its start), a column per concept
one.units                # {"hourly_energy.electricity.total": "kWh", ...}
one.provenance           # release, clock, what one model stands for, NREL's file and its checksum

many = load_profiles(ids, "comstock", "DC", "/path/to/data", columns=["hourly_energy.electricity.total"])
many.values["hourly_energy.electricity.total"]   # array: a row per model in the order of ids, a column per hour
```

- Pass `None` for `ids` to get every model that is stored.
- Ask only for the columns you need: 1,000 models take 35 MB of memory per column.
- Files are compared with the manifest before they are read. A model that was not downloaded is an error that says how
  to get it.
- To get a place's load, multiply each model by its weight from the stock table and add up. In ComStock a model has
  several rows; add up their weights first.

## How it is stored

`<data root>/hourly/2025/<release folder>/upgrade=0/state=DC/part-00000.parquet` and so on. Each file holds up to 50
models, one block (row group) of 8,760 rows per model, with columns `model_id`, `hour_beginning` and those above as
32-bit numbers. A model takes about 145 KB; DC takes 182 MB for homes and 244 MB for commercial buildings.
