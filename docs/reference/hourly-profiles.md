# Hourly energy profiles, one per modelled building

**What this is for:** the annual tables say how much energy a modelled building uses in a year. These profiles say
**when**: one figure for each of the 8,760 hours of 2018, by fuel and main use.

**Who needs it:** anyone who needs the shape of the load, such as peaks, evenings or cold mornings.

**Before you use the commercial profiles,** read [what to be careful with](#commercial-profiles-what-to-be-careful-with):
the load peaks too early in the day, and most models ran on other places' weather.

To get the data, see the [runbook](../runbooks/download-hourly-profiles.md). Code: `src/microgrid/profiles/` (what is
kept, reading) and `src/microgrid/datasets/timeseries.py` (fetching, storing). A **model** is one simulated home
(ResStock) or commercial building (ComStock).

## What is kept

All figures are kWh in one hour (unit `kWh per hour`), for **one model, not multiplied by its weight**: one dwelling unit in ResStock, one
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
apart. The ontology's [`hourly_energy` family](./ontology.md#the-hourly_energy-family) defines every column. The reader and
the download command take units and definitions from it, and stop if it and the store's columns differ.

## What was thrown away

- The **15-minute detail**. Four steps are added into one hour, so a peak shorter than an hour is flattened.
- The **fine end uses** (lighting, plug loads, cooking, fans, refrigeration and so on). They are together in
  `other_uses`; for fuel oil, propane and district energy only the total is kept.
- Everything that is not energy use: emissions, indoor temperatures, weather, schedules.
- The raw files. The manifest keeps each one's address, size and checksum, so any of them
  [can be fetched again](../runbooks/download-hourly-profiles.md#get-one-buildings-raw-file-back). About half were
  compared with the store by size only: [what the checks prove](./download-checks.md).

## The clock

| Question | Answer |
|---|---|
| What does `hour_beginning` mean? | The start of the hour: 00:00 is midnight to 1 a.m. |
| Which clock? | Eastern **Standard** Time all year, in every state. It never jumps. |
| In summer? | Add one hour for the time on the wall: 18:00 in July is 7 p.m. to 8 p.m. |
| Which year? | 2018, with 2018's weather and weekdays (1 January was a Monday). 8,760 hours, no leap day. |

**NREL stamps the end of each 15 minutes.** The first stamp of the year is 00:15 and the last is 00:00 on 1 January
2019. The hour that begins at 00:00 is therefore the four values stamped 00:15, 00:30, 00:45 and 01:00. Grouping by
the hour in the stamp instead would shift a quarter of the energy into the next hour.

NREL says so in `AGENT_GUIDE.md`, at the top of the
[same store](https://oedi-data-lake.s3.amazonaws.com/nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/AGENT_GUIDE.md):
"Aggregate and timeseries timestamps are 15-minute period-ending in EST". (Its README files do not mention it. The same
guide warns that weather files are in local standard time, another clock.) The files agree. For DC:

- **ResStock:** the outdoor temperature in the files equals NREL's weather file at the stamp (0.0002 °C apart on
  average). Moved by 15 minutes it is 0.17 °C apart. Weather files of this kind are stamped at the end of the hour.
- **ComStock:** outdoor lights that switch at midnight and 6 a.m. first show the change at the stamps 00:15 and 06:15.
- **Standard time:** from March to November those lights switch at the stamps 23:15 and 05:15, so habits follow the
  clocks on the wall while the stamps do not. They go on at the stamp 19:45 on 21 June; sunset in DC is about 19:36
  standard time.

**The command tests this in every file it fetches.** The middle of the daylight is noon by the sun. Where that falls on
an Eastern Standard Time clock follows from the longitude: 12:08 in DC, 12:57 in the middle of Illinois. Homes' files
have the sunlight; commercial files have outdoor lights that go off by day. If noon is too far from where it should be, the
run stops, says what it found and stores nothing of that batch.

| | Longitude used | Allowed | Found so far | What the test cannot see |
|---|---|---|---|---|
| Homes | The home's weather station | 5 minutes | at most 0.6, in 6,006 files | A shift of less than about 5 minutes |
| Commercial | The middle of the state it was simulated in | 30 minutes | at most 18.6, in 4,978 files | A shift of 15 minutes, because the real place can be 27.8 minutes from the middle (El Paso, Texas) |

Both limits catch a file that is an hour or more off, in every state of the 48. A home's limit also catches one step of 15
minutes. The limits were tightened after these files were stored (from 35 minutes for both); the result kept in the
manifest for every file is within them.

A file that does not show the daylight, for example because the outdoor lights are on a timer, is stored, and the command prints how
many files confirmed the clock. In the four places downloaded so far (Philadelphia, Richmond, Alexandria and Cuyahoga
County, 10,984 files) all did. DC was stored before the test existed, so the manifest has no result for its 2,921 files. The
review tested 108 of them from freshly fetched raw files, and all passed. The rest cannot be tested without fetching the
raw files again, because the hourly totals do not hold the daylight.

**A model simulated in another time zone has its whole day shifted.** Its stamps are right, but its people live by their
own clocks: a building simulated in Central time opens an hour late here. Its first hour of 1 January is the last of its
31 December. This matters in Eastern states too, because ComStock lends models between states. In Ohio 536 of the 3,571
commercial models were simulated in Central time (6.1% of the commercial electricity); in Cuyahoga County 59 of 1,655
(3.5%). Nothing is moved back. The reader counts these models for you, in `provenance.cautions`. It knows each county's time
zone from the middle of the county (census gazetteer of 2020) on the OpenStreetMap time zone map; the second review
([section 6](../validation/s1-fix-passes-review-2.md)) counted the same numbers.

The store records for each commercial model the state, county and weather file it was simulated in, from the annual
table's `in.as_simulated_*` fields, and for each home the weather station. See `provenance.simulated` below. This is not
where the building stands.

## Commercial profiles: what to be careful with

**The load peaks too early in the day.** In DC the highest hour is 10:00 on 3 July. That is what ComStock gives; it is
in NREL's own totals too. Meters show something else. NREL compared ComStock with Pepco's meters in DC
([2022 report](https://docs.nlr.gov/docs/fy22osti/80889.pdf), figures 230 and 302): on the ten highest summer days the
model peaks **2.5 hours too early**, on an average summer day 0.7 hours. Metered load stays nearly flat until late
afternoon; the model's falls. That was an earlier release. The present one has the same shape, but nobody has published
the comparison for it `[verify]`.

So late-afternoon commercial load is probably too low and late-morning load too high. This affects:

- **battery sizing:** the hours a battery has to cover;
- **the value of solar:** midday solar matches the modelled load better than the real one;
- **shared peaks:** how far the peaks of offices and homes fall together.

**Most models did not run on local weather.** ComStock lends models between places. Share of each place's commercial
electricity that comes from models run on a weather station in the city or at its airport:

| Place | Share | Station |
|---|---|---|
| Washington, DC | 46% | Washington National |
| Philadelphia | 43% | Northeast Philadelphia, Philadelphia International |
| Alexandria | 29% | Washington National |
| Richmond | 9% | Richmond (Byrd Field) |
| Cuyahoga County | 11% | Burke Lakefront, Cleveland |

Hot and cold hours therefore do not fall together as they would in one place, and the combined peak is probably a little
too low and too spread. Do not pair these profiles hour by hour with the local weather, for example to fit a temperature
model. Homes ran on the weather station NREL chose for their own county.

## How exact the numbers are

`scripts/check_hourly_profiles.py` compares every model with the annual tables. For DC (1,259 homes, 1,662 commercial
buildings), with no allowance beyond the rounding of the published figures:

- the hours add up to the annual figure within 0.15 kWh a year for homes (0.29 for heating, which is two of NREL's
  columns) and 2.31 kWh for commercial buildings (the largest miss is on 11.8 million kWh), after the ratio described next;
- weighted electricity for all of DC is 2,942,669,054 kWh for homes (annual table 2,942,668,744) and 6,157,578,707 kWh
  for commercial buildings (annual table 6,157,578,968).

**ComStock's gas, oil, propane and district energy are 0.067% higher here than in the annual table.** The ratio is the
same in every model, 1.00067, which is the ratio between two definitions of the Btu. NREL's conversion of the time
series appears to have mixed them. Electricity is not affected. The profiles are kept as published; divide by 1.00066947
to match the annual table.

**Do not check against NREL's monthly electricity columns.** They differ from NREL's own 15-minute series by up to 13%
for a model in a month, although the year agrees. Nobody knows why. Use the annual figures.

**End uses must add up to NREL's total in every hour,** within what rounding explains. A model with an hour outside that
is refused. The allowance for an hour is, for each column compared (the end uses of the fuel, and the total):

| Rounding | Allowance per column | In an hour of 1 kWh | In an hour of 666 kWh |
|---|---|---|---|
| NREL rounds each 15-minute value to 0.00001 kWh | 4 × 0.000005 kWh | 0.00002 kWh | 0.00002 kWh |
| The values are 32-bit numbers, exact to 1 part in 16.8 million | The hour's total ÷ 16.8 million | 0.00000006 kWh | 0.00004 kWh |

- **Why the second is counted once per column.** A total of n end uses takes n - 1 additions. If they are done in 32-bit
  numbers, each is rounded; so are the end uses and the total when they are stored. That makes n + 1 roundings. That
  NREL adds in 32-bit numbers is our reading of its figures, not something it states.
- **It matters only in very large buildings.** Until December 2026 two such roundings were allowed in all. That refused
  ComStock model 89792 in Delaware (4.97 GWh of gas a year) for one hour of 666 kWh: it was 0.000165 kWh off, and
  0.000159 was allowed. Now 0.000239 is.
- **A real gap is still refused.** With the most columns a commercial fuel has, twelve, the second part is under a
  millionth of the hour's use. In an ordinary building it is next to nothing, and the limit is what it was.

**Traces of negative use.** Some models dip below zero for a few 15-minute steps, mostly refrigerators in homes. In DC it
is seven models with less than 0.05 kWh a year each. An hour of a kept column that comes out negative is stored as zero.
A model is refused only if the dips in one of NREL's columns add up to more than 1 kWh a year (`--negative-kwh`). The
manifest records the limit with every file, and per model `negative_kwh` (the dips in NREL's columns) and `zeroed_kwh`
(how much higher our year is because of the zeros). The DC models were stored before this and have the first in words
only. In such an hour, net electricity is not exactly the total plus solar.

## Reading the data

```python
from microgrid.profiles import load_profile, load_profiles, load_weighted_total

one = load_profile("123", "resstock", "DC", "/path/to/data")
one.data                 # table: a row per hour (indexed by its start), a column per concept
one.units                # {"hourly_energy.electricity.total": "kWh per hour", ...}, from the ontology
one.definitions          # what each column means, in words, from the ontology
one.provenance           # release, clock, what one model stands for, NREL's file and its checksum

one.provenance.simulated # where the model was simulated
one.provenance.cautions  # what to be careful with, in sentences

many = load_profiles(ids, "comstock", "DC", "/path/to/data", columns=["hourly_energy.electricity.total"])
many.values["hourly_energy.electricity.total"]   # array: a row per model in the order of ids, a column per hour

place = load_weighted_total(weights, "comstock", "DC", "/path/to/data")   # weights: {model id: weight}
place.data               # table: kWh of all these models together, each times its weight
```

- Pass `None` for `ids` to get every model that is stored.
- Ask only for the columns you need: 1,000 models take 35 MB of memory per column.
- Files are compared with the manifest before they are read. A model that was not downloaded is an error that says how
  to get it.

### A whole place

A place's load is every model there times its weight, added up. The weights come from the stock table. In ComStock a model
has several rows, so its weights are added up first. For the homes of Cuyahoga County:

```python
from microgrid.profiles import load_weighted_total
from microgrid.stock import build_stock_table

root = "/path/to/data"
table = build_stock_table("resstock", "2025_release_1", "amy2018", "OH", root).table
table = table[table["location_county"] == "39035"]
weights = table.groupby("model_id", observed=True)["weight"].sum().to_dict()

place = load_weighted_total(
    weights, "resstock", "OH", root,
    columns=["hourly_energy.electricity.total"],
    leave_out=["130280", "250234", "516610"],     # refused by the download
)
place.data.idxmax()                    # the hour of highest demand: 1 July 19:00
place.left_out.share_of_weight         # 0.0012: 0.12% of the homes are missing from the figures
place.left_out.share_of_electricity    # 0.0003: with 0.03% of their electricity
```

**`leave_out` is for models that the download refused.** Without it, a model that has no profile is an error, because a total
that silently lacks a building is wrong. Downloading it again does not help: it is refused again. The refused models of the
places stored so far are the three above; the [runbook](../runbooks/download-hourly-profiles.md#2-download) says why.

- What is left out is not in any figure, and nothing is scaled up for it. The share is in `left_out` and is the first
  sentence of `provenance.cautions`.
- The share of electricity comes from NREL's annual tables, so they must be in the data folder.
- A model that has no weight in the list, or that is stored after all, cannot be left out. The error says so.
- Where nothing was refused, drop `leave_out`.

## How it is stored

`<data root>/hourly/2025/<release folder>/upgrade=0/state=DC/part-00000.parquet` and so on. Each file holds up to 50
models, one block (row group) of 8,760 rows per model, with columns `model_id`, `hour_beginning` and those above as
32-bit numbers. Each energy column states the unit `kWh`: the energy in the hour of its row. A file that states another
unit is refused. A model takes about 145 KB; DC takes 182 MB for homes and 244 MB for commercial buildings.
