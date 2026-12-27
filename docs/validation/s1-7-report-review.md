# Review of the building stock report (S1-7) and the reference data under it (S1-7a)

Independent review, 2026-12-27, of commit `7847a16`. The reviewer changed no code. Real data was only read.

## 1. Verdict

**Pass with conditions.** Every number checked is right. The report leaves out things a reader needs to use the numbers
safely. Mend D1, D2 and D3 before the reports go to the owner as stage 1's deliverable. D4 to D6 can follow.

| No. | Severity | Defect | Test that fails until it is mended |
|---|---|---|---|
| D1 | High | A known-bad figure is shown without its warning. Warnings are only in section 2, not in the summary or section 4 | `test_d1_...[1]`, `[4]` |
| D2 | High | The report promises "the energy they use in a year" but gives electricity and gas only, and never says so | `test_d2_...` |
| D3 | Medium | The headline puts the census's homes above electricity for NREL's homes, without a word | `test_d3_...` |
| D4 | Medium | A name not written as NREL writes it is reported as a city NREL does not name | `test_d4_...` |
| D5 | Low | The note that counts can be too narrow is far from the counts | `test_d5_...` |
| D6 | Low | Two notes are about things the report does not show | `test_d6_...` |

The tests are in `tests/reports/test_qa_stock_report.py`.

## 2. The numbers

The reviewer's own code read NREL's raw parquet files and the census files, grouped the raw values itself, and used
neither `microgrid.stock` nor `microgrid.reference`. It covered more than was asked: every figure in every table of
sections 1, 3 and 4.

| Report | Homes rows | Commercial rows | Census homes, 2015-2019 | Occupied |
|---|---|---|---|---|
| Cleveland (also with scaling) | 868 | 14,351 | 212,161 | 170,549 |
| Cuyahoga County | 2,537 | 37,800 | 618,395 | 540,965 |
| DC | 1,259 | 19,216 | 315,176 | 284,386 |
| Philadelphia | 2,754 | 31,398 | 685,956 | 601,337 |
| Richmond | 410 | 10,535 | 100,458 | 90,301 |
| Alexandria | 308 | 4,257 | 76,357 | 70,598 |
| Maryland | 9,940 | 134,266 | 2,448,422 | 2,205,204 |
| Virginia | 14,131 | 188,132 | 3,514,032 | 3,151,045 |

- **3,237 figures recomputed. Largest relative difference: 6.5e-14,** which is computer rounding.
- **Rounding:** all of them follow the rule as the report states it, and each text in the JSON file is in the Markdown.
- **Ranges:** worked out again for five of the reports (Cleveland, Cuyahoga, Maryland, Richmond, Alexandria), with
  separate code and other random draws (1,000 repeats). The ends differ by 2.6% of the range's width in the middle case,
  7% at the 99th percentile and 11% at most. That is what other random draws give. This checks the arithmetic of the
  method, not the method.
- **"(fixed)"** is on every figure that cannot vary in the reviewer's repeats, and on no other.

## 3. How places are selected

- **Cleveland homes:** 868 rows named `OH, Cleveland`, all in Cuyahoga County.
- **Cleveland commercial:** 10,948 rows with a tract in both lists, 2,233 in the 2010 list only, 1,170 in the 2020 list
  only, 296,243 in neither. They add up to Ohio's 310,594. The report prints the same counts.
- **Nothing twice, nothing dropped:** no model appears twice in one tract. No tract is on different sides of the
  half-inside line in the two censuses.
- **A made-up place of two counties** (Cuyahoga and Lake): 2,955 and 43,390 rows, 721,359 census homes (618,395 + 102,964).
  All agree with the raw files.
- **A city under a name ResStock does not have** falls back to the county. The word CAUTION is in sections 1, 2, 3 and 5,
  and the city's own census count is shown for comparison. See D4 for the wording.

## 4. Census, scaling, warnings and marks

- **Vintage:** Cleveland has 211,387 homes in 2012-2016, 212,161 in 2015-2019 and 202,579 in 2017-2021. Each agrees with
  the census's file. 2018-2022 is not on disk: the report is refused, and the error names the file and its address.
- **Scaling (Cleveland, 0.963):** only the energy totals of homes and their ranges changed, by exactly the ratio. Each
  table with such a total is marked SCALED. Shares, energy per home and everything commercial are the same.
- **Warnings** are in full and where they belong: Richmond's in Richmond and in Virginia, not in Alexandria;
  Pennsylvania's in Philadelphia; Maryland's in Maryland. DC, Cleveland and Cuyahoga have none.
- **Marks:** in nine reports, "(no range)", "[few models]" and the "too wide" note are where the summaries have them and
  nowhere else. Section 6 lists every one. No real report has a figure marked "[too narrow]"; only made-up data tests it.
- A cell with "(no range)" does not show that it is also carried by few models. Section 6 does. That is acceptable.

## 5. Defects

**D1. Warnings are away from the figures.** `warnings.yaml` says they are "shown in reports beside the figures they
affect". They are not. Maryland's headline gives commercial electricity of 16,000 (15,700 to 16,300) GWh, which looks
precise; the warning that it is about 20% low for reasons unknown comes later. Richmond's table gives 14,100 buildings
with no sign that the count "is not believable". The county caution, by contrast, is repeated in four sections.

**D2. Other fuels are missing and nobody says so.** Share of the modelled energy that is neither electricity nor gas:

| | DC | MD | OH | PA | VA |
|---|---|---|---|---|---|
| Homes | 1% | 11% | 6% | 19% | 8% |
| Commercial | 11% | 6% | 1% | 9% | 5% |

(Fuel oil, propane, and for commercial buildings district heating and cooling. NREL's raw totals, whole states.) A
reader sees Maryland's 8.4% of homes heated by oil with almost no gas and no hint of where their heating energy is.

**D3. The headline mixes two counts of homes.** Cleveland: 212,161 homes and 1,630 GWh. Dividing gives 7,680 kWh per
home; the report's own figure is 7,380. With the 2017-2021 census the gap is 9%. Section 3 explains it; section 1 does not.

**D4. A misspelt name.** With `name: City of Cleveland`, the report says "ResStock does not name City of Cleveland" and
uses the whole county, 2,537 models of homes instead of 868. NREL does name Cleveland. The caution should say that the
spelling may be the cause.

**D5.** The note that ranges on building counts can be far too narrow is in the list at the end of section 4. It belongs
under the table by building use.

**D6.** "Models carrying the figure: if this is far below models ..." is about a column of another program's output.
"floor_area is a representative value ..." is in the section on homes, which shows no floor area.

## 6. Wording: exact replacements

1. **Section 1, under the headline table, if warnings exist (D1):** "WARNING: some figures here have a known problem. See
   the warnings in section 2 before you use them." Repeat the full warnings at the top of section 4.
2. **Section 1, first sentence (D2):** "This report describes the buildings of {name} and the electricity and gas they use
   in a year." Add to section 2: "Only electricity and gas are given. Fuel oil, propane, wood, and heating or cooling
   bought from a district plant are left out, so these figures are not all the energy the buildings use."
3. **Section 1, under the headline table, unless scaled (D3):** "Home electricity is for NREL's count of homes ({n}), not
   the census count above. Do not divide one by the other; energy per home is in section 3."
4. **Caution on the county (D4):** "CAUTION: ResStock has no homes under the name {name}. Either NREL does not name this
   city, or the name in outside/places.yaml is not written as NREL writes it (such as Cleveland, OH). So every figure on
   homes is for all of census county {codes}, not for the city alone. Commercial figures are for the city."
5. **Under the table by building use (D5):** "The ranges on Buildings can be much too narrow, above all for retail and
   lodging. Use floor area to compare sizes."
6. **Gap to utility sales:** the reader is sent to a file for the ratios. Put them in. For Ohio: "In Ohio, NREL's
   total is 12% above utility sales for home electricity and 13% above for home gas, 20% below for commercial electricity
   and 47% below for commercial gas." The figures for each state are in the table of `s1-6-outside-checks.md`, section 1.
7. **Pennsylvania warning,** add: "In this report it affects the health care row and the commercial totals." In
   Philadelphia, hospitals are 14% of the commercial floor area and 27% of the electricity.
8. **Richmond:** the report calls floor area "the more reliable measure of size", but Richmond's is also the highest per
   resident of the 148 counties compared (815 ft2, middle value 185; `s1-6-outside-checks.md`, section 8). Add to the
   warning: "Its commercial floor area per resident is also the highest of the 148, so read that with care too."
9. **Section 6, first paragraph:** "there are too few models to say" is not the only cause. Use: "but it is not known how
   far it could move; the reason is in the table."
10. **Rounding:** add "The ratio of the two home counts has three digits." The rule as written gives it two.
11. **Census count,** add: "It depends on the survey years chosen: DC has 315,176 homes in 2015-2019 and 344,306 in
    2017-2021."
12. **Words:** add "Multifamily 2 to 4: a building of two to four homes. Multifamily 5 plus: five or more." and "To
    compare gas with a bill: one therm is about 29.3 kWh." In the entry on heat pumps, "Use annual_energy by fuel to tell
    them apart" means nothing to this reader; delete it.

Commercial size is led by floor area, in the headline and in every table. That is right.

## 7. Robustness

Refused with one line that says what is wrong, code 2, and nothing written: a missing census, places or tract file; an
unknown place; a place in two states; a county that does not exist; a tract list that matches no building; a state or a
product not downloaded; a negative seed; writing into the data folder, also through a link to it.

**Same seed, same report:** two runs were identical byte for byte. An earlier pair was not, for a good reason: something
outside this review changed `manifest.json` in the data folder at 15:24 UTC on 2026-12-27, after which the
downloads count as checked for completeness and that note is gone. Reports made before then should be made again.

## 8. Not verified

- Whether the ranges hold the true value as often as they should: see the reviews of S1-5 and S1-5b.
- Pennsylvania and Ohio as whole-state reports. Their tables were read, for the places in them and for D2.
- The land shares in `cleveland_tracts.csv`, which were taken as given.
- NREL's figures against metered use of any city. No such data was available.
- Who or what changed `manifest.json`, and whether its new completeness record is right.
