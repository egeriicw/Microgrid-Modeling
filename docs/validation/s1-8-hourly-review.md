# Review of the hourly energy profiles (S1-8, DC trial)

Independent review, 2026-12-27, of commit `5737025`. The reviewer changed no code and read the stored data only.
Raw files were fetched from NREL's public store, compared and deleted.

## 1. Verdict

**Pass with conditions.** The DC store is right and may be used downstream. The cities can be downloaded the same way
**after D1 and D2 are mended**; otherwise homes in Ohio are refused and a county never becomes complete.

| No. | Severity | Defect | Test that fails until it is mended |
|---|---|---|---|
| D1 | High for the cities, none for DC | A home is refused when its refrigerator dips more than 0.1 kWh a year below zero. In a sample of 508 homes in Cuyahoga County 2 were refused (524116: 0.192 kWh, 325462: 0.132 kWh). Their hours are otherwise sound | `test_a_refrigerator_trace_as_large_as_ohios_does_not_cost_the_home` |
| D2 | Medium | If every model of a batch fails, the run stops with an error, even if the batch is one model. So a second run with only the bad model left ends with exit code 2, not the list and code 1 the runbook promises | `test_one_bad_model_alone_in_the_last_batch_...`, `test_a_second_run_with_only_the_bad_model_left_...` |
| D3 | Low | The check script prints "at most X off" for the model nearest its own limit, not the largest miss. It prints 1.387 kWh for commercial electricity; the largest is 2.303 (model 79471). The reference page's "1.42 kWh" is too small for the same reason. All are within the limits | `test_the_largest_difference_is_the_one_that_is_printed` |
| D4 | Medium, text | The reference page does not say that most DC commercial models were simulated with other places' weather (section 6) | none |
| D5 | Medium, text | The reference page does not say that ComStock's commercial load falls off too early in the afternoon, which NREL itself measured against Pepco meters (section 5) | none |
| D6 | Low, text | "NREL's README files do not say" what the stamps mean. NREL's `AGENT_GUIDE.md`, in the same store, does | none |

## 2. Hourly values

The reviewer's own code, written from the documentation, reduced **all 2,921 raw files** (every checksum matched the
manifest) and compared every column and hour.

| | Models | Model-hours | Values | Largest difference |
|---|---|---|---|---|
| Homes | 1,259 | 11,028,840 | 143,374,920 | 0.000013 kWh |
| Commercial | 1,662 | 14,559,120 | 218,386,800 | 0.0078 kWh (model 24690, a negative trace set to zero); 0.00024 kWh in all others |

**Weighted totals against NREL's own.** NREL publishes DC totals per building type every 15 minutes. Added up, they
agree with the weighted store in **every hour** within 4 parts in 10 million for total electricity and for gas (cooling:
4 in a million). The commercial peak is the same hour and size: 3 July, 10:00, 1,555 MW. This confirms values, weights
and hours together.

## 3. Time stamps and clock

**Finding: a stamp marks the end of its 15 minutes, in Eastern Standard Time all year, for both products.** Confidence:
practically certain. `hour_beginning` follows from it correctly.

| Method | Homes | Commercial |
|---|---|---|
| **Input schedules.** NREL publishes each model's input. Its first row or entry is 00:00 to 00:15 | 3 homes, 3 schedules: the row stamped 00:15 is input row 1, with no difference. One step off gives a clear error | 8 buildings: lighting fits best at the same place in all 8, exactly in 6 |
| **Same, in summer** | Exactly 4 steps earlier: habits follow the wall clock, stamps do not | The same (the school has other schedules in summer) |
| **Sun** | Middle of the sunlit stamps is 0.2 minutes from solar noon in Eastern Standard Time, over 365 days | Middle of the time that outdoor lights are off: within 1 minute, winter and summer |
| **Weather file** | Temperature equal at the same stamp; 0.17 °C apart if moved by 15 minutes | not in the files |
| **NREL's own words** | `AGENT_GUIDE.md`: "15-minute period-ending in EST" | the same |

The sun rules out daylight time, UTC and any whole-hour error. The input schedules settle start against end.

**Other time zones.** The files of other states are also in Eastern Standard Time. Checked: 2 commercial models
simulated in Illinois and western Kentucky (one hour later than local time), 2 in Colorado's folder (one and two
hours), 1 home in Colorado (two hours). For these, the first one or two hours of 1 January are the last hours of the
model's 31 December, moved to the front.

- Refusing other states was a sound precaution, but it is **no longer needed for the label**: it would be true anywhere.
  To lift it, repeat the schedule test for one model per time zone and say in the documentation how local time is found.
- The refusal also looks at the wrong thing. **Ohio is accepted, yet 536 of its 3,571 commercial models (6.1% of
  electricity) were simulated in Central time**; for Cuyahoga 59 of 1,655 (3.5%). Their label is right, but their
  working day comes one hour late for Ohio. (Counties in Central time listed from memory `[verify]`.)

## 4. Annual agreement, end uses and negative traces

- **Annual table:** every model, fuel and kept end use agrees. Homes: at most 0.148 kWh (0.284 for heating, two source
  columns). Commercial electricity: at most 2.303 kWh on 11.8 million. That is rounding.
- **The ratio on ComStock's other fuels is one ratio.** Fitted per fuel, parts per million above 1:

| Gas | Fuel oil | Propane | District heating | District cooling | Two Btu definitions |
|---|---|---|---|---|---|
| 669.53 ± 0.02 | 669.56 ± 0.22 | 669.25 ± 0.34 | 669.43 ± 0.08 | 669.56 ± 0.04 | 669.47 |

  After it, what is left has the size of rounding (0.8 kWh). The Btu explanation fits; it is an inference, as NREL does
  not state it. The annual table is probably the right one, so the hours are 0.067% high. **Keeping them as published is
  the right call**: the effect is far below any other uncertainty. The reader's provenance should mention it.
- **The check's limits are honest.** They follow from rounding, and a two-step error fails. The script cannot see a shift
  in time, because a year's sum does not change.
- **NREL's monthly electricity columns must not be used as a check.** They differ from NREL's own series by up to 13%
  for a model in a month, although the year agrees. We do not know why.
- **End uses:** the source columns are those of the annual mapping: heat pump backup is in heating, fans and pumps are
  not. `other_uses` is never negative. Solar is only in `pv` and `net`; net is total plus pv within 0.00004 kWh.
- **Negative traces:** all 7 DC cases are recorded, and there are no others in the 2,921 files. Effect on the stored year:
  nothing in the 5 homes, 0.02 kWh or less in the 2 commercial buildings.
- **The 0.1 kWh limit is too tight** (D1). Of 1,059 sampled homes in Philadelphia and Cuyahoga, 12 had traces and 2 were
  over the limit. All were refrigerators, which are not a column of their own. A limit of about 1 kWh, or one that
  applies only to kept columns, would do. An existing test refuses 0.12 kWh of *cooling* and may need to change.

## 5. Do the shapes make sense?

| DC, weighted | Homes | Commercial | Together |
|---|---|---|---|
| Peak (Eastern Standard Time) | Thu 4 Jan, 20:00, 829 MW | Tue 3 Jul, 10:00, 1,555 MW | 3 Jul, 11:00, 2,151 MW |
| Average | 336 MW | 703 MW | 1,039 MW |
| Load factor (average over peak) | 0.41 | 0.45 | 0.48 |
| Summer weekday peak, wall clock | 7 to 8 p.m. | 11 a.m. to noon | |
| Winter weekday peak, wall clock | 8 to 9 p.m., second one 7 to 8 a.m. | 10 to 11 a.m. | |
| Summer weekday against weekend, peak hour | 544 / 538 MW | 1,306 / 871 MW | |

**Homes** look right: an evening peak, a winter peak in the cold spell of early January, a second peak in summer.

**Commercial: the 10:00 peak is what ComStock gives, and it is earlier than meters show.**

- It is in NREL's own totals (section 2) and is not a fault of ours. Large offices are 58% of the load. Their
  equipment and lighting peak late in the morning, and their load falls from 760 MW at 11 a.m. to 555 MW at 4 p.m.
- NREL compared ComStock with Pepco's meters in DC ([End-Use Load Profiles report, 2022](https://docs.nlr.gov/docs/fy22osti/80889.pdf),
  figures 230 and 302; 340 meter samples for large offices). On the ten highest summer days the model's peak is **2.5
  hours too early**; on an average summer day 0.7 hours. The metered load stays nearly flat until late afternoon; the
  model's does not. For large hotels the report says the shape is "too strongly morning peaking".
- That comparison was made with an earlier ComStock release. The present one has the same shape in DC, but nobody has
  published the comparison for it `[verify]`.
- Berkeley Lab says office load "often peaks in the early afternoon" ([Price 2010](https://www.osti.gov/servlets/purl/985909)).
- The whole PJM grid had its five highest hours of summer 2018 at 4 to 5 p.m. ([PJM](https://www.pjm.com/-/media/planning/res-adeq/load-forecast/20181017-summer-2018-peaks-and-5cps.ashx)).
  In that hour our commercial load is at 73% to 82% of its own peak that day. Not a like-for-like test: Pepco's
  zone (5,993 MW on 28 August) includes Maryland suburbs.

**What it means:** the late-afternoon commercial load is probably too low and the late-morning load too high. That
affects battery sizing, the value of solar, and any peak shared between homes and offices.

## 6. Weather: most DC commercial models were not run on DC's weather

ComStock lends models between places. Of DC's 1,662 commercial models, 184 were simulated in DC, 789 in Virginia, 597 in
North Carolina and 92 in Georgia. Only 46% of the weighted electricity comes from models run on the Washington National
weather file; 57 weather files are in use.

Effect: hot and cold hours do not fall together as they would in one place. In summer, daily cooling follows DC's
temperature with a correlation of 0.91 for models on DC's weather and 0.85 for the others. The combined peak is probably
a little too low and too spread; we did not measure by how much. Never pair one of these profiles with DC weather hour
by hour, for example to fit a temperature model, without checking where it was simulated
(`in.as_simulated_weather_file_2018`). ResStock homes all use Washington National.

## 7. Downloader and storage

Checked on a fake store, all as they should be except D2: a run killed between writing and recording a part, a damaged
file of the right length, a truncated file, a missing file, a model asked for twice, 16 workers, two states at once, a new
model in the store, too little disk space, a full disk, the completeness record, manifest entries.

- **32-bit numbers are safe.** The largest hour is 5,933 kWh, stored to 0.0005 kWh. Weighted sums done in 32 bits are
  within 1 in a million of 64 bits.
- **Reading:** one model 0.05 s (0.3 s the first time); all commercial models 2.9 s for one column, 4.6 s for all.

## 8. The four states and the cities

| | Homes: models, raw size | Commercial: models, raw size |
|---|---|---|
| Maryland | 9,940, 65.9 GB | 1,839, 3.3 GB |
| Pennsylvania | 22,949, 151.3 GB | 4,276, 7.6 GB |
| Virginia | 14,131, 93.8 GB | 2,176, 4.0 GB |
| Ohio | 21,112, 141.7 GB | 3,571, 6.4 GB |
| Baltimore city | 1,218, 7.8 GB | 1,486, 2.6 GB |
| Philadelphia | 2,754, 18.0 GB | 1,753, 3.1 GB |
| Alexandria | 308, 2.0 GB | 1,101, 1.9 GB |
| Richmond city | 410, 2.7 GB | 1,410, 2.4 GB |
| Cuyahoga County | 2,537, 17.1 GB | 1,655, 3.0 GB |

**Nothing is missing.** In all four states and DC, the models in the annual table and the files in the state's folder
are the same set. NREL files a borrowed model under the state that uses it (one checked file is identical in Illinois'
and Ohio's folder).

**Trial with the shipped reduction**, nothing kept: all commercial models of Baltimore, Cuyahoga, Philadelphia and
Richmond (6,304) were accepted, and 551 of Philadelphia's homes. Of 508 Cuyahoga homes, 2 were refused (D1).

## 9. For the owner

1. **The commercial afternoon.** Show the profiles as NREL publishes them, with a warning, or correct the shape towards
   the metered one? A correction changes the numbers. Recommended now: publish as is, with the warning.
2. **Borrowed weather and, in Ohio, borrowed time zones.** Accept and state it, or move the Central models by an hour?
   Recommended: accept and state it.

## 10. Not verified

- Who made the Btu mix-up, and the cause of the monthly differences.
- ComStock 2025 Release 3 against meters; no metered DC data was available here.
- Alexandria's commercial models and most homes outside DC were not run through the reduction.
- The builder's times for a full state, and behaviour on a slow home connection.
