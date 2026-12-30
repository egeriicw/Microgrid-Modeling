# Outside checks on the NREL stock tables (S1-6)

Date: 2026-12-24. Every table below is printed by `scripts/outside_checks.py`; sources and checksums are in section 10.
Figures marked `[verify]` come from memory or are explanations we could not test. No conclusion rests on them.

**ResStock** (homes) and **ComStock** (commercial buildings) are NREL's modelled buildings. We compare their totals for
2018 with what utilities sold and what surveys counted. A **ratio** is model divided by outside figure: 1.00 is a
match, 1.20 is 20% too high.

## 1. The answer

| State | Homes: electricity | Homes: gas | Commercial: electricity | Commercial: gas | Homes counted / census |
|---|---|---|---|---|---|
| DC | 1.14 | 0.71 | 0.75 | 0.35 | 1.01 |
| MD | 1.22 | 0.89 | 0.54 | 0.26 | 1.03 |
| PA | 1.12 | 1.04 | 0.80 | 0.40 | 1.02 |
| VA | 1.12 | 0.84 | 0.75 | 0.50 | 1.02 |
| OH | 1.12 | 1.13 | 0.80 | 0.53 | 1.03 |

An exact commercial model would score about **0.68 for electricity and 0.48 for gas**, not 1.00, because ComStock
leaves out some kinds of building and EIA's commercial figure includes things that are not buildings (section 8).

1. **Our import is not the cause of any gap we found.** It reproduces NREL's raw totals to six decimals in all five
   states (Table 0).
2. **How many homes, and what kind: close everywhere, including the cities.** This is partly circular, because
   ResStock is built from census data. Its counts follow an *older* survey (2012-2016) scaled up to a newer national
   total, so fast-growing places are short: DC by 7% and Richmond by 6% against the 2017-2021 survey.
3. **Homes use too much electricity in the model:** 12-14% above utility sales in four places and 22% in Maryland.
   Only part of this is explained.
4. **Home gas use is uneven:** close in Pennsylvania, 13% high in Ohio, 11-29% low in Maryland, Virginia and DC.
   Unexplained.
5. **Commercial totals are low mostly because of coverage, except in Maryland,** which stays about 20% low for
   electricity and 45% low for gas after allowing for it. Unexplained.
6. **Two local commercial counts do not look believable:** Richmond has more than twice as many commercial buildings
   as the census has business sites, and Pennsylvania has about as much hospital floor area as CBECS gives to
   Pennsylvania, New York and New Jersey together.
7. **Cleveland holds 39% of Cuyahoga County's modelled commercial buildings** (10,199 of 26,153).

How we label a gap: **close** is within 5%; **explained** means figures in this report account for it; everything else
is **unexplained**, even where we have a guess.

## 2. Is it our import?

No. The same totals come out of NREL's raw files and out of the project's stock table.

**Table 0. The project's import against NREL's raw files**

| Product | State | Raw rows | Imported rows | Count ratio | Electricity ratio | Gas ratio |
|---|---|---|---|---|---|---|
| resstock | DC | 1,259 | 1,259 | 1.000000 | 1.000000 | 1.000000 |
| resstock | MD | 9,940 | 9,940 | 1.000000 | 1.000000 | 1.000000 |
| resstock | PA | 22,949 | 22,949 | 1.000000 | 1.000000 | 1.000000 |
| resstock | VA | 14,131 | 14,131 | 1.000000 | 1.000000 | 1.000000 |
| resstock | OH | 21,112 | 21,112 | 1.000000 | 1.000000 | 1.000000 |
| comstock | DC | 19,216 | 19,216 | 1.000000 | 1.000000 | 1.000000 |
| comstock | MD | 134,266 | 134,266 | 1.000000 | 1.000000 | 1.000000 |
| comstock | PA | 304,246 | 304,246 | 1.000000 | 1.000000 | 1.000000 |
| comstock | VA | 188,132 | 188,132 | 1.000000 | 1.000000 | 1.000000 |
| comstock | OH | 310,594 | 310,594 | 1.000000 | 1.000000 | 1.000000 |

This shows the import loses and duplicates nothing. It does not show that NREL's figures are right. In the raw files
we also checked that no ResStock model repeats, that no ComStock model repeats within a tract, and that every row
belongs to its state.

## 3. Electricity

**Table 1a. Homes: electricity, 2018**

| State | ResStock TWh | ResStock less solar | EIA sales TWh | Ratio | Ratio, sampling range |
|---|---|---|---|---|---|
| DC | 2.9 | 2.9 | 2.6 | **1.14** | 1.09 to 1.18 |
| MD | 34.3 | 34.1 | 28.1 | **1.22** | 1.21 to 1.23 |
| PA | 62.8 | 62.7 | 55.9 | **1.12** | 1.11 to 1.13 |
| VA | 54.0 | 53.9 | 48.0 | **1.12** | 1.11 to 1.13 |
| OH | 61.2 | 61.2 | 54.5 | **1.12** | 1.11 to 1.13 |

The range covers sampling only (which homes happened to be modelled).

**Table 1b. Commercial buildings, and the two sectors together, 2018**

| State | ComStock TWh | EIA sales TWh | Ratio | Both sectors, model | Both, EIA | Both, ratio |
|---|---|---|---|---|---|---|
| DC | 6.2 | 8.2 | **0.75** | 9.1 | 10.8 | 0.84 |
| MD | 16.0 | 29.5 | **0.54** | 50.3 | 57.7 | 0.87 |
| PA | 34.5 | 43.2 | **0.80** | 97.3 | 99.1 | 0.98 |
| VA | 39.2 | 52.3 | **0.75** | 93.2 | 100.2 | 0.93 |
| OH | 37.9 | 47.2 | **0.80** | 99.1 | 101.6 | 0.97 |

**Table 1c. Homes and customers, 2018**

| State | ResStock homes | Occupied | EIA customers | All / EIA | Occupied / EIA | ResStock kWh per occupied home | EIA kWh per customer | Ratio |
|---|---|---|---|---|---|---|---|---|
| DC | 319,665 | 287,927 | 274,613 | 1.16 | 1.05 | 9,912 | 9,440 | 1.05 |
| MD | 2,523,803 | 2,273,453 | 2,332,517 | 1.08 | 0.97 | 14,634 | 12,064 | 1.21 |
| PA | 5,826,835 | 5,170,748 | 5,390,428 | 1.08 | 0.96 | 11,746 | 10,370 | 1.13 |
| VA | 3,587,913 | 3,218,229 | 3,431,574 | 1.05 | 0.94 | 16,159 | 13,977 | 1.16 |
| OH | 5,360,414 | 4,819,346 | 4,964,855 | 1.08 | 0.97 | 12,291 | 10,967 | 1.12 |

| Comparison | Reading |
|---|---|
| Homes, DC PA VA OH: 1.12 to 1.14 | **Partly explained.** Homes nobody lives in add about 3%, and the scaling-up of the home count adds 1-3% (section 5). The rest is unexplained |
| Homes, MD: 1.22 | **Unexplained.** Same small adjustments apply. Use per home is 21% above EIA's per customer, the largest of the five |
| Commercial, DC PA VA OH: 0.75 to 0.80 | **Explained gap**, and slightly higher than coverage alone predicts (section 8) |
| Commercial, MD: 0.54 | **Unexplained**, after allowing for coverage |
| Occupied homes per customer: 0.94 to 0.97; DC 1.05 | **Close, in the expected direction.** A vacant home can still have an account. DC is above 1.00, which fits several homes sharing one account `[verify]` |

- **What EIA includes that the model does not.** EIA's commercial sales include street lighting, data centres and
  municipal services (its form instructions say so), and sewage plants (its glossary). Rooftop solar does not matter
  here: it changes the ResStock totals by under 1%.
- **Maryland pulls in opposite directions:** homes far too high, commercial far too low. Added together the state is at
  0.87, similar to DC (0.84) and below PA, VA and OH (0.93 to 0.98). One possible cause is apartment buildings billed on
  commercial tariffs, which would move sales from one column to the other `[verify]`. It could explain part of both
  gaps but not the 13% missing overall.

## 4. Gas and other fuels

Conversion: the model's kWh times 3,412.14 is Btu. EIA's cubic feet times its own heat content for that state (about
1,040 to 1,070 Btu per cubic foot) is Btu. TBtu is a trillion Btu. Our conversion agrees with EIA's own Btu figures
within 0.5%, and EIA's gas pages match its state data system exactly.

**Table 2. Natural gas, 2018**

| Sector | State | Model TWh | Model TBtu | EIA million cu ft | 1,000 Btu per cu ft | EIA TBtu | Ratio | Ratio, sampling range |
|---|---|---|---|---|---|---|---|---|
| Homes | DC | 2.82 | 9.6 | 13,112 | 1.036 | 13.6 | **0.71** | 0.66 to 0.76 |
| Homes | MD | 23.58 | 80.5 | 86,397 | 1.044 | 90.2 | **0.89** | 0.87 to 0.91 |
| Homes | PA | 79.98 | 272.9 | 252,722 | 1.039 | 262.6 | **1.04** | 1.02 to 1.05 |
| Homes | VA | 23.27 | 79.4 | 89,036 | 1.058 | 94.2 | **0.84** | 0.82 to 0.86 |
| Homes | OH | 106.70 | 364.1 | 301,232 | 1.067 | 321.4 | **1.13** | 1.12 to 1.15 |
| Commercial | DC | 1.76 | 6.0 | 16,621 | 1.036 | 17.2 | **0.35** | not given |
| Commercial | MD | 6.09 | 20.8 | 77,310 | 1.044 | 80.7 | **0.26** | not given |
| Commercial | PA | 20.02 | 68.3 | 165,119 | 1.039 | 171.6 | **0.40** | not given |
| Commercial | VA | 11.58 | 39.5 | 74,282 | 1.058 | 78.6 | **0.50** | not given |
| Commercial | OH | 29.68 | 101.3 | 178,992 | 1.067 | 191.0 | **0.53** | not given |

| Comparison | Reading |
|---|---|
| Homes, PA: 1.04 | **Close** |
| Homes, OH: 1.13 | **Unexplained**, too high |
| Homes, MD 0.89, VA 0.84, DC 0.71 | **Unexplained**, too low. The share of homes heated by gas matches the census (Table 4c), so the shortfall is in gas used per home, not in how many homes have gas |
| Commercial, OH 0.53, VA 0.50 | **Explained gap** (0.48 expected) |
| Commercial, PA 0.40 | **Partly explained** |
| Commercial, DC 0.35, MD 0.26 | **Unexplained**, well below 0.48 |

**Table 3a. Fuel oil (with kerosene) and propane in homes, 2018**

| Fuel | State | ResStock TBtu | Models using it | EIA TBtu | Ratio |
|---|---|---|---|---|---|
| Fuel oil | DC | 0.17 ± 0.10 | 17 | 0.68 | too small |
| Propane | DC | 0.07 ± 0.05 | 16 | 0.00 | too small |
| Fuel oil | MD | 18.75 ± 1.21 | 862 | 14.67 | 1.28 |
| Propane | MD | 6.45 ± 0.62 | 734 | 7.14 | 0.90 |
| Fuel oil | PA | 92.48 ± 2.72 | 4032 | 87.21 | 1.06 |
| Propane | PA | 20.83 ± 1.20 | 2492 | 20.77 | 1.00 |
| Fuel oil | VA | 12.14 ± 0.92 | 656 | 11.74 | 1.03 |
| Propane | VA | 9.82 ± 0.76 | 1160 | 12.12 | 0.81 |
| Fuel oil | OH | 10.34 ± 1.00 | 370 | 8.90 | 1.16 |
| Propane | OH | 27.33 ± 1.53 | 1640 | 18.91 | 1.45 |

The ± is half of the sampling range. Oil and propane rest on far fewer models than electricity, and EIA's state
figures for them are estimates, so read these loosely. DC is too small to judge. Oil is close in VA, near in PA and
high in OH and MD; propane matches in PA, is low in MD and VA, and is 45% high in OH (**unexplained**).

**Table 3b. Wood, which ResStock does not report**

| State | Occupied ResStock homes heated mainly by wood | Wood burned in homes, EIA TBtu | ResStock energy, all fuels TBtu | Wood's share if added | EIA wood per such home, million Btu |
|---|---|---|---|---|---|
| DC | 0 | 0.0 | 19.9 | 0% | none |
| MD | 22,851 | 5.9 | 222.8 | 3% | 258 |
| PA | 119,589 | 35.4 | 600.5 | 6% | 296 |
| VA | 54,081 | 13.8 | 285.5 | 5% | 256 |
| OH | 68,554 | 21.7 | 610.6 | 3% | 316 |

**ResStock's missing wood** is about 3-6% of home energy in the four states with any. It is not only the homes that
heat mainly with wood: EIA's figure works out at 250 to 320 million Btu for each such home, about three times what
an average home uses in all fuels in these states (75 to 94 million Btu in EIA's 2020 home survey, RECS). So much of the wood is probably burned as
a second fuel, which these ResStock files do not represent. EIA's state wood figures are themselves
estimates.

**Table 3c. Fuel oil and propane in commercial buildings, 2018**

| Fuel | State | ComStock TBtu | EIA TBtu | Ratio |
|---|---|---|---|---|
| Fuel oil | DC | 0.04 | 0.55 | too small |
| Propane | DC | 0.03 | 0.00 | too small |
| Fuel oil | MD | 1.76 | 7.43 | 0.24 |
| Propane | MD | 0.42 | 2.63 | 0.16 |
| Fuel oil | PA | 6.42 | 20.37 | 0.31 |
| Propane | PA | 1.49 | 8.41 | 0.18 |
| Fuel oil | VA | 2.30 | 10.51 | 0.22 |
| Propane | VA | 0.72 | 7.48 | 0.10 |
| Fuel oil | OH | 0.73 | 12.33 | 0.06 |
| Propane | OH | 0.28 | 4.31 | 0.07 |

Commercial oil and propane are at 0.06 to 0.31. That is too low for coverage alone; do not use ComStock for these two
fuels in these states without saying so. **Unexplained.**

## 5. Homes against the census

We could not find a statement on disk of which census survey ResStock is built on, so we use the 2015-2019 American
Community Survey (ACS), as briefed `[verify]`. Then we tested which survey the numbers follow.

**Table 4a. Homes against the census survey**

| Place | Models | ResStock homes | ACS 2015-19 | Ratio | Sampling range | ResStock occupied | ACS occupied | Ratio | Vacant, ResStock | Vacant, ACS |
|---|---|---|---|---|---|---|---|---|---|---|
| MD | 9,940 | 2,523,803 | 2,448,422 | **1.031** | fixed | 2,273,453 | 2,205,204 | 1.031 | 10% | 10% |
| PA | 22,949 | 5,826,835 | 5,693,314 | **1.023** | fixed | 5,170,748 | 5,053,106 | 1.023 | 11% | 11% |
| VA | 14,131 | 3,587,913 | 3,514,032 | **1.021** | fixed | 3,218,229 | 3,151,045 | 1.021 | 10% | 10% |
| OH | 21,112 | 5,360,414 | 5,202,304 | **1.030** | fixed | 4,819,346 | 4,676,358 | 1.031 | 10% | 10% |
| District of Columbia | 1,259 | 319,665 | 315,176 | **1.014** | fixed | 287,927 | 284,386 | 1.012 | 10% | 10% |
| Philadelphia PA | 2,754 | 699,251 | 685,956 | **1.019** | 0.99 to 1.05 | 613,431 | 601,337 | 1.020 | 12% | 12% |
| Richmond city VA | 410 | 104,101 | 100,458 | **1.036** | 0.95 to 1.12 | 93,690 | 90,301 | 1.038 | 10% | 10% |
| Alexandria city VA | 308 | 78,202 | 76,357 | **1.024** | 0.93 to 1.12 | 72,109 | 70,598 | 1.021 | 8% | 8% |
| Cuyahoga County OH | 2,537 | 644,154 | 618,395 | **1.042** | 1.01 to 1.07 | 564,428 | 540,965 | 1.043 | 12% | 13% |
| Cleveland city OH | 868 | 220,388 | 212,161 | **1.039** | 0.98 to 1.10 | 178,240 | 170,549 | 1.045 | 19% | 20% |

Each ResStock row stands for 253.903672727 homes. Times 550,000 that is 139,647,020.0.
National homes, ACS 5-year: 2012-2016: 134,054,899; 2015-2019: 137,428,986; 2017-2021: 139,647,020

"Fixed" means the whole state: every model has the same weight, so the count cannot vary by sampling.

**Table 4b. Which census survey ResStock's counts follow**

| Place | ResStock homes | ACS 2012-16 | ACS 2012-16 scaled to the 2017-21 national count | ResStock / scaled | ResStock / ACS 2015-19 | ResStock / ACS 2017-21 |
|---|---|---|---|---|---|---|
| MD | 2,523,803 | 2,421,909 | 2,522,939 | **1.000** | 1.031 | 1.003 |
| PA | 5,826,835 | 5,592,175 | 5,825,453 | **1.000** | 1.023 | 1.017 |
| VA | 3,587,913 | 3,445,357 | 3,589,081 | **1.000** | 1.021 | 0.998 |
| OH | 5,360,414 | 5,146,944 | 5,361,650 | **1.000** | 1.030 | 1.024 |
| District of Columbia | 319,665 | 306,711 | 319,505 | **1.000** | 1.014 | 0.928 |
| Philadelphia PA | 699,251 | 671,125 | 699,121 | **1.000** | 1.019 | 0.970 |
| Richmond city VA | 104,101 | 99,883 | 104,050 | **1.000** | 1.036 | 0.944 |
| Alexandria city VA | 78,202 | 75,087 | 78,219 | **1.000** | 1.024 | 0.977 |
| Cuyahoga County OH | 644,154 | 618,673 | 644,481 | **0.999** | 1.042 | 1.045 |
| Cleveland city OH | 220,388 | 211,387 | 220,205 | **1.001** | 1.039 | 1.088 |

**What this shows.** Two exact-looking matches settle the question from the data itself:

- Each ResStock row stands for 253.9037 homes. For 550,000 rows nationally (a sample size we inferred, not read) that
  is 139,647,020, exactly the census count of US homes for 2017-2021.
- Spread by the **2012-2016** survey, that total reproduces ResStock's count in every state and city here within 0.1%.

So ResStock shares out a recent national total using an older map of where homes are. **For the user:** counts for
places that grew quickly are low, and for places that shrank or grew slowly they are high (Cleveland is 9% above the
2017-2021 survey, Ohio 2%). A project that needs today's number of homes should set it from the census and use ResStock for the mix.

**Table 4c. Main heating fuel, occupied homes: ResStock % / ACS 2015-19 %**

| Place | Gas | Electricity | Fuel oil | Propane | Wood | Other, none |
|---|---|---|---|---|---|---|
| MD | 45 / 44 | 42 / 42 | 8 / 8 | 3 / 3 | 1 / 1 | 0 / 1 |
| PA | 52 / 51 | 24 / 23 | 16 / 16 | 4 / 4 | 2 / 3 | 1 / 2 |
| VA | 33 / 33 | 58 / 55 | 4 / 5 | 3 / 4 | 2 / 2 | 0 / 1 |
| OH | 67 / 66 | 24 / 24 | 2 / 2 | 5 / 5 | 1 / 2 | 0 / 1 |
| District of Columbia | 54 / 52 | 44 / 43 | 1 / 1 | 1 / 1 | 0 / 0 | 1 / 2 |
| Philadelphia PA | 75 / 74 | 20 / 20 | 4 / 4 | 0 / 1 | 0 / 0 | 0 / 1 |
| Richmond city VA | 39 / 38 | 54 / 54 | 6 / 6 | 1 / 1 | 0 / 0 | 0 / 1 |
| Alexandria city VA | 51 / 49 | 48 / 47 | 0 / 1 | 0 / 1 | 0 / 0 | 1 / 1 |
| Cuyahoga County OH | 85 / 83 | 14 / 15 | 0 / 0 | 0 / 1 | 0 / 0 | 1 / 1 |
| Cleveland city OH | 84 / 82 | 15 / 16 | 0 / 0 | 0 / 1 | 0 / 0 | 0 / 1 |

**Table 4d. Kind of building, all homes: ResStock % / ACS 2015-19 %**

| Place | Detached | Attached | 2-4 units | 5+ units | Mobile, other |
|---|---|---|---|---|---|
| MD | 51 / 51 | 21 / 21 | 4 / 4 | 22 / 22 | 1 / 1 |
| PA | 57 / 57 | 19 / 19 | 8 / 8 | 12 / 12 | 4 / 4 |
| VA | 61 / 62 | 11 / 11 | 4 / 4 | 18 / 18 | 5 / 5 |
| OH | 68 / 69 | 5 / 5 | 9 / 9 | 14 / 14 | 4 / 4 |
| District of Columbia | 12 / 12 | 24 / 24 | 10 / 10 | 54 / 54 | 0 / 0 |
| Philadelphia PA | 8 / 8 | 58 / 58 | 14 / 14 | 19 / 19 | 0 / 0 |
| Richmond city VA | 49 / 48 | 7 / 8 | 11 / 11 | 32 / 33 | 1 / 1 |
| Alexandria city VA | 13 / 14 | 21 / 21 | 4 / 4 | 61 / 61 | 0 / 0 |
| Cuyahoga County OH | 59 / 59 | 5 / 5 | 12 / 13 | 23 / 23 | 1 / 1 |
| Cleveland city OH | 47 / 47 | 6 / 6 | 24 / 25 | 22 / 22 | 1 / 1 |

**Table 4e. Year built, all homes: ResStock % / ACS 2015-19 %**

| Place | Before 1940 | 1940-59 | 1960-79 | 1980-99 | 2000 on |
|---|---|---|---|---|---|
| MD | 12 / 12 | 17 / 17 | 26 / 26 | 30 / 30 | 16 / 16 |
| PA | 26 / 26 | 21 / 21 | 23 / 23 | 19 / 19 | 11 / 11 |
| VA | 7 / 7 | 13 / 13 | 26 / 26 | 32 / 32 | 21 / 21 |
| OH | 20 / 20 | 20 / 20 | 26 / 26 | 21 / 21 | 12 / 13 |
| District of Columbia | 34 / 34 | 25 / 24 | 18 / 18 | 7 / 8 | 15 / 15 |
| Philadelphia PA | 43 / 42 | 27 / 28 | 18 / 18 | 7 / 7 | 5 / 6 |
| Richmond city VA | 31 / 32 | 25 / 24 | 24 / 24 | 12 / 11 | 9 / 9 |
| Alexandria city VA | 8 / 8 | 21 / 21 | 35 / 33 | 21 / 21 | 16 / 16 |
| Cuyahoga County OH | 30 / 30 | 30 / 29 | 24 / 24 | 12 / 11 | 5 / 6 |
| Cleveland city OH | 53 / 53 | 24 / 24 | 13 / 13 | 5 / 6 | 5 / 5 |

**Reading: close**, within 3 percentage points everywhere, including the small cities. Because ResStock is built from
these surveys, this shows the tables hold together. It is not independent proof.

## 6. Cleveland and the other cities

ComStock gives a census tract, not a city. We listed the tracts in Cleveland from the census's block files, for both
the 2010 and 2020 censuses.

**Table 5a. Which census ComStock's tract codes come from**

| Area | Codes in ComStock | Tracts in 2010 census | Tracts in 2020 census | In both (buildings) | Only in 2010 | Only in 2020 | In neither |
|---|---|---|---|---|---|---|---|
| DC | 225 | 179 | 206 | 150 (71%) | 25 (19%) | 50 (10%) | 0 (0%) |
| MD | 1524 | 1406 | 1475 | 1230 (86%) | 117 (8%) | 177 (6%) | 0 (0%) |
| PA | 3599 | 3218 | 3446 | 2900 (86%) | 218 (7%) | 481 (7%) | 0 (0%) |
| VA | 2300 | 1907 | 2198 | 1540 (74%) | 239 (14%) | 520 (12%) | 1 (0%) |
| OH | 3439 | 2952 | 3168 | 2595 (81%) | 325 (11%) | 519 (8%) | 0 (0%) |
| Cuyahoga County | 484 | 447 | 428 | 376 (84%) | 65 (10%) | 43 (6%) | 0 (0%) |

Of 924 codes found only in 2010, 918 have a 2020 replacement that is also in ComStock.

**The suspected mix is real.** ComStock uses tract codes from both censuses, in every state, and nearly always both the
old tract and its replacement hold buildings. Joining to a single-year tract map would lose 6-19% of the buildings, depending on
the state and the year chosen. Use both. We could not tell whether NREL's weights allow for the overlap.
One Virginia code (`51019050100`, Bedford County, 9 buildings) is in neither list.

**Table 5b. Cleveland's commercial buildings in ComStock**

| Area | Tract codes | Buildings | Million sq ft | Electricity TWh | Share of county (each) |
|---|---|---|---|---|---|
| Cuyahoga County | 484 | 26,153 | 386.6 | 5.16 |  |
| **Cleveland: tracts mostly inside the city** | 199 | 10,199 | 150.0 | 1.96 | 39% / 39% / 38% |
| Check: tracts at least 99% inside | 198 | 10,163 | 149.8 | 1.96 | 39% / 39% / 38% |
| Check: any tract touching the city | 200 | 10,216 | 150.1 | 1.96 | 39% / 39% / 38% |
| Check: each tract split by land area | 200 | 10,193 | 150.0 | 1.96 | 39% / 39% / 38% |

Tract codes of either census listed as Cleveland: 201. Same code, different answer by census: 0.

The city's edge follows tract edges almost exactly, so the way we draw the line makes no real difference. Cleveland's
homes are 34% of the county's in ResStock (Table 4a), so a somewhat larger share of its commercial buildings is plausible.
We have no outside count of Cleveland's commercial buildings to compare with.

**The tract list** is `/home/user/microgrid-data/outside/cleveland_tracts.csv`: 202 codes touching the city, 201 of
them marked `in_cleveland`. To rebuild it, download the two block-to-place files and the block relationship file listed
in section 10, then run:

```bash
uv run python scripts/outside_checks.py --data-root /home/user/microgrid-data \
    --write-tracts /home/user/microgrid-data/outside/cleveland_tracts.csv --census-place 3916000
```

It adds up the land area of each tract's blocks inside the city and keeps tracts at least half inside.

**Table 5c. Commercial buildings by city**

| Place | Buildings | Million sq ft | Electricity TWh | kWh per sq ft | Distinct models | Warehouses | Hospitals |
|---|---|---|---|---|---|---|---|
| District of Columbia | 10,040 | 449.1 | 6.16 | 13.7 | 1662 | 1,695 | 42 |
| Philadelphia PA | 17,410 | 350.9 | 5.18 | 14.8 | 1753 | 6,469 | 241 |
| Richmond city VA | 14,148 | 184.7 | 2.65 | 14.3 | 1410 | 5,659 | 0 |
| Alexandria city VA | 4,893 | 112.9 | 1.62 | 14.4 | 1101 | 1,074 | 21 |
| Cuyahoga County OH | 26,153 | 386.6 | 5.16 | 13.3 | 1655 | 10,187 | 39 |
| Cleveland city OH | 10,199 | 150.0 | 1.96 | 13.1 | 1300 | 5,033 | 15 |

## 7. Energy per home and per square foot

**Table 6a. Electricity per occupied home, kWh**

| State | ResStock, 2018 | EIA per customer, 2018 | RECS state, 2020 | Ratio | RECS division, 2020 | Ratio | Heating degree days 2018 / 2020 | Cooling degree days 2018 / 2020 |
|---|---|---|---|---|---|---|---|---|
| DC | 9,912 | 9,440 | 7,020 | 1.41 | 13,089 | 0.76 | 3,842 / 3,317 | 2,048 / 1,735 |
| MD | 14,634 | 12,064 | 11,526 | 1.27 | 13,089 | 1.12 | 4,647 / 4,021 | 1,361 / 1,251 |
| PA | 11,746 | 10,370 | 10,248 | 1.15 | 8,275 | 1.42 | 5,760 / 5,186 | 893 / 844 |
| VA | 16,159 | 13,977 | 12,937 | 1.25 | 13,089 | 1.23 | 4,322 / 3,763 | 1,404 / 1,204 |
| OH | 12,291 | 10,967 | 10,278 | 1.20 | 9,345 | 1.32 | 5,765 / 5,250 | 1,062 / 876 |

RECS is EIA's home survey for **2020**; the model is **2018**. Degree days (a measure of how cold or hot the year was)
show 2020 needed 9-14% less heating and 5-18% less cooling, and it was the first pandemic year. So a ratio somewhat above
1.00 is expected against RECS. EIA's 2018 sales per customer is the fairer test, and the model is 5% (DC) to 21% (MD)
above it. **Unexplained** beyond the weather. The two outside sources also disagree with each other: for DC, RECS is
26% below EIA's sales per customer. The division average is a poor yardstick for DC, because it covers everything from Delaware
to Florida.

**Table 6b. Commercial electricity, kWh per square foot, 2018**

| State | ComStock | CBECS division, all buildings | Ratio | CBECS national, same mix of types | Ratio |
|---|---|---|---|---|---|
| DC | 13.7 | 14.4 | 0.95 | 14.2 | 0.96 |
| MD | 13.1 | 14.4 | 0.91 | 12.2 | 1.08 |
| PA | 14.1 | 12.1 | 1.16 | 13.4 | 1.05 |
| VA | 14.9 | 14.4 | 1.03 | 13.0 | 1.14 |
| OH | 14.3 | 11.7 | 1.22 | 12.6 | 1.13 |

**Table 6c. The same by kind of building (kWh per square foot)**

| CBECS activity | ComStock, five states | CBECS, US | Ratio | ComStock 1,000 sq ft each | CBECS each |
|---|---|---|---|---|---|
| Education | 12.2 | 9.4 | 1.29 | 33.9 | 31.2 |
| Enclosed and strip malls | 26.2 | 19.6 | 1.34 | 8.2 | 33.5 |
| Food sales | 50.3 | 53.3 | 0.94 | 37.3 | 6.2 |
| Food service | 58.3 | 43.8 | 1.33 | 3.5 | 4.8 |
| Inpatient | 23.7 | 28.8 | 0.82 | 235.8 | 251.0 |
| Lodging | 14.6 | 14.4 | 1.02 | 25.5 | 33.7 |
| Office | 13.1 | 13.6 | 0.96 | 16.5 | 17.2 |
| Outpatient | 20.8 | 17.5 | 1.19 | 21.2 | 13.6 |
| Retail (other than mall) | 14.8 | 13.7 | 1.08 | 11.4 | 14.8 |
| Warehouse and storage | 6.4 | 5.4 | 1.18 | 14.6 | 17.4 |

CBECS is EIA's commercial building survey, also for 2018, so there is no year mismatch. **Reading: close in DC and PA;
MD, VA and OH are 8-14% high** against the same mix of building types. Schools, restaurants and strip malls run about
30% high, hospitals 18% low. Matching ComStock's types to CBECS's is our judgment. CBECS counts enclosed malls
with strip malls, so that row is not like for like.

So Maryland's low commercial total does not come from low energy per square foot. Either the model has too little floor
area there, or EIA's Maryland figure holds more that is not buildings.

## 8. What ComStock covers

**Table 7a. How much of the commercial stock ComStock covers**

| CBECS 2018, whole US | Kinds ComStock models | Kinds it does not |
|---|---|---|
| Buildings | 63% | 37% |
| Floor area | 75% | 25% |
| Electricity | 79% | 21% |
| Natural gas | 76% | 24% |

CBECS buildings / EIA commercial, US 2018: electricity 0.866, gas 0.629.
Expected ComStock / EIA if ComStock were exact: electricity 0.68, gas 0.48.

This is worked out from CBECS, by adding up the kinds of building ComStock has a type for. ComStock has no churches,
theatres, police stations, repair shops, stand-alone laboratories or vacant buildings. NREL's own
statement of its coverage was not among the sources we could use `[verify]`.

**Table 7b. What is left after allowing for coverage**

| State | Electricity, model / EIA | Divided by expected | Gas, model / EIA | Divided by expected | Modelled sq ft per resident | EIA commercial kWh per resident | Modelled kWh per resident |
|---|---|---|---|---|---|---|---|
| DC | 0.75 | 1.10 | 0.35 | 0.73 | 638 | 11,699 | 8,747 |
| MD | 0.54 | 0.79 | 0.26 | 0.54 | 201 | 4,890 | 2,641 |
| PA | 0.80 | 1.17 | 0.40 | 0.84 | 192 | 3,374 | 2,695 |
| VA | 0.75 | 1.10 | 0.50 | 1.06 | 310 | 6,141 | 4,605 |
| OH | 0.80 | 1.18 | 0.53 | 1.11 | 227 | 4,040 | 3,242 |
| US, CBECS |  |  |  |  | 220 | 4,228 | 2,880 |

**Expected ratio** = what CBECS buildings use as a share of EIA commercial sales (0.866 for electricity) times the
share of that in kinds ComStock models (0.79). It is a national average applied to states, so treat differences under about 15% as
noise.

- **DC and VA (1.10) are consistent with coverage alone.** PA (1.17) and OH (1.18) are a little high.
- **MD (0.79) is the odd one out,** and its gas (0.54) more so.
- **Virginia's match may be luck.** The model gives Virginia 310 sq ft of commercial space per resident against 220
  nationally, while EIA's figure is swollen by data centres, which ComStock models only inside offices. Two errors may
  be cancelling `[verify]`.

**Table 7c. Virginia against its census division**

| Kind | Area | Share of division's people | ComStock buildings | CBECS, South Atlantic | Share | ComStock million sq ft | CBECS million sq ft | Share | ComStock sq ft each | CBECS sq ft each |
|---|---|---|---|---|---|---|---|---|---|---|
| Warehouses | VA | 13% | 43,069 | 154,000 | 28% | 475 | 3,034 | 16% | 11,031 | 19,701 |
| Offices | VA | 13% | 45,558 | 184,000 | 25% | 830 | 3,253 | 26% | 18,220 | 17,679 |
| Warehouses | DC + MD + VA | 23% | 66,886 | 154,000 | 43% | 842 | 3,034 | 28% | 12,594 | 19,701 |
| Offices | DC + MD + VA | 23% | 69,659 | 184,000 | 38% | 1,500 | 3,253 | 46% | 21,537 | 17,679 |

CBECS standard errors, South Atlantic buildings: Warehouse and storage 25%; Office 17%.

CBECS standard errors, South Atlantic floor area: Warehouse and storage 18%; Office 15%.

Warehouses of 5,000 sq ft or less, DC: 70%; US, CBECS: 44%.

Warehouses of 5,000 sq ft or less, MD: 50%; US, CBECS: 44%.

Warehouses of 5,000 sq ft or less, PA: 48%; US, CBECS: 44%.

Warehouses of 5,000 sq ft or less, VA: 63%; US, CBECS: 44%.

Warehouses of 5,000 sq ft or less, OH: 39%; US, CBECS: 44%.

**Table 7d. Is Richmond's count plausible?**

| Place | People | ComStock buildings | Business sites (census) | Buildings per site | Warehouses | Warehouses per 1,000 people | Commercial sq ft per person |
|---|---|---|---|---|---|---|---|
| Richmond city VA | 226,622 | 14,148 | 6,260 | 2.26 | 5,659 | 25.0 | 815 |
| Alexandria city VA | 157,613 | 4,893 | 4,625 | 1.06 | 1,074 | 6.8 | 717 |
| District of Columbia | 692,683 | 10,040 | 23,751 | 0.42 | 1,695 | 2.4 | 648 |
| Philadelphia PA | 1,579,075 | 17,410 | 28,509 | 0.61 | 6,469 | 4.1 | 222 |
| Cuyahoga County OH | 1,247,451 | 26,153 | 32,254 | 0.81 | 10,187 | 8.2 | 310 |
| Median of 148 counties of 50,000+ people | 132,068 | 1,918 | 2,710 | 0.64 | 426 | 2.9 | 185 |

Richmond's rank among those 148 counties by per_firm: 1.

Richmond's rank among those 148 counties by houses_per_1000: 1.

Richmond's rank among those 148 counties by ft2_each: 1.

Richmond warehouses of 5,000 sq ft or less: 3,672 of 5,659,
6.0 of 52.1 million sq ft.
155 models; the five largest carry 3,633 of the buildings.
Warehouses are 14% of the city's kWh.

**Virginia's warehouses: floor area plausible, count doubtful.** Virginia has 13% of the division's people and 16% of
its warehouse floor area, but 28% of its warehouses, because the model's are small. The survey's count is
uncertain (standard error 25%), so the state count is high but not impossible.

**Richmond: not believable as a count.** The model has 14,148 commercial buildings where the census counts 6,260
business sites. That is 2.3 buildings per site, against a middle value of 0.64, and first of 148 counties. It also
ranks first for warehouses per person and for commercial floor area per person. Business sites leave out most
government offices, and Richmond is a state capital, but that cannot supply 8,000 buildings. The small warehouses distort the
building count much more than the energy: those of 5,000 sq ft or less are 26% of the city's buildings and 3% of its
floor area. Dropping them would still leave Richmond high. The error is in NREL's weights, not our import (Table 0).

**Table 7e. Hospitals**

| State | Hospital buildings | Million sq ft | Models | Sq ft per resident | Share of commercial kWh |
|---|---|---|---|---|---|
| DC | 42 | 9.2 | 10 | 13.0 | 4% |
| MD | 102 | 24.9 | 24 | 4.1 | 4% |
| OH | 208 | 65.8 | 24 | 5.6 | 4% |
| PA | 1,078 | 236.6 | 77 | 18.5 | 17% |
| VA | 168 | 40.6 | 19 | 4.8 | 3% |
| US, CBECS | 9,000 | 2,259.0 |  | 6.9 |  |

All of NJ, NY and PA, CBECS: 276 million sq ft of hospitals (standard error 23%). Pennsylvania has 31% of the people.

**Pennsylvania's hospitals: not believable.** 237 million sq ft is 86% of what CBECS gives to New Jersey, New York and
Pennsylvania together, for 31% of the people. Hospitals are 17% of Pennsylvania's modelled commercial electricity, 3-4%
elsewhere. This probably accounts for Pennsylvania's commercial total being on the high side. The model also puts no
hospital in Richmond.

## 9. What these checks do and do not establish

**They establish**
- The project reads NREL's files without losing or repeating anything.
- ResStock's counts and mix of homes agree with the census for five states and the cities, and we know which survey
  they follow.
- ResStock overstates 2018 home electricity in all five places, by more than sampling can explain.
- ComStock's shortfall against EIA is about the size its coverage predicts in DC, PA, VA and OH, and not in Maryland.
- ComStock's local counts can be badly wrong even where a state total looks fine (Richmond, Pennsylvania's hospitals).

**They do not establish**
- That any hourly shape or peak is right. These are annual totals only.
- That a city's energy total is right. We have no utility sales by city; only home counts and mix were checked there.
- Why homes are high, why Maryland is off, or why gas is uneven.
- Any range for ComStock. Its method is under review, so none is given.
  **Later correction (2026-12-28):** the method is no longer under review. It was replaced on 2026-12-24, and ComStock
  figures now have ranges: see [`stock-ranges.md`](../reference/stock-ranges.md). The tables here still have none.
- That matches on home counts are independent evidence. They are not.

**For the owner to weigh (we changed nothing):** showing home electricity beside the state's sales ratio; warning on
commercial *building counts* for Richmond; treating Maryland's commercial results as low confidence; matching ComStock tracts to both
censuses.

### What could not be done

- **The census data service now refuses requests without a key.** We used the Census Bureau's published bulk files for
  the same surveys instead.
- **One bulk file, heating fuel 2015-2019 (B25040), was refused twice** by the census site. The same table was read from the
  bureau's older by-state files. The script checks that those files give the same housing counts as the newer ones.
- **There is no tract-to-place file** in the 2020 relationship folder we were pointed to, so the city list is built from
  blocks, which is more exact.
- NREL's web documentation was outside the addresses this task could use. No outside check of ComStock's floor area by city exists in
  the sources we could reach.

## 10. Sources

All downloaded 2026-12-24 to `/home/user/microgrid-data/outside/`. `--checksums` prints this list again. To reproduce
the tables offline: `uv run python scripts/outside_checks.py --data-root /home/user/microgrid-data` (about two minutes).

Definitions used: EIA glossary (sectors), EIA-861 instructions (what counts as commercial sales), CBECS building types,
and the State Energy Data System's technical notes.

| File under `outside/` | Address | SHA-256 |
|---|---|---|
| `census/ACS2019_Table_Shells.csv` | <https://www2.census.gov/programs-surveys/acs/summary_file/2019/prototype/ACS2019_Table_Shells.csv> | `120f5520e00525bdfeb1c048bff9d4ca0676ae89bf9bec7b086b0d91ef0e610a` |
| `census/TAB2010_TAB2020_ST39.zip` | <https://www2.census.gov/geo/docs/maps-data/data/rel2020/t10t20/TAB2010_TAB2020_ST39.zip> | `0bff24c4b558f52439e051d85b355eba70f6ebba330078d28a30b2f5fb34c7f7` |
| `census/acs2016_5yr_seq_lookup.txt` | <https://www2.census.gov/programs-surveys/acs/summary_file/2016/documentation/user_tools/ACS_5yr_Seq_Table_Number_Lookup.txt> | `24f9e3f637567f2162080d60679befe7afc3c7beffad0ee3ec1bb4dbc6a55913` |
| `census/acs2019_5yr_seq_lookup.txt` | <https://www2.census.gov/programs-surveys/acs/summary_file/2019/documentation/user_tools/ACS_5yr_Seq_Table_Number_Lookup.txt> | `19687946ed8c7bf8405d613b746de8c9da2ff1909a3b8a730a19d241d1b3ff2b` |
| `census/acsdt5y2019-b01003.dat` | <https://www2.census.gov/programs-surveys/acs/summary_file/2019/prototype/5YRData/acsdt5y2019-b01003.dat> | `70e30fd7fdcef3aba956b174baca16ab1dc7b1bd23902b77882abe87e51912da` |
| `census/acsdt5y2019-b25001.dat` | <https://www2.census.gov/programs-surveys/acs/summary_file/2019/prototype/5YRData/acsdt5y2019-b25001.dat> | `db9ca73647b42d803aa5879e92a9dcaca8ef83e6592b2241376c31613148dc72` |
| `census/acsdt5y2019-b25002.dat` | <https://www2.census.gov/programs-surveys/acs/summary_file/2019/prototype/5YRData/acsdt5y2019-b25002.dat> | `9e85a760eb18d28d4068571717ed3ed0145e82e0f9bcf3e5eede90122dcb7dd1` |
| `census/acsdt5y2019-b25024.dat` | <https://www2.census.gov/programs-surveys/acs/summary_file/2019/prototype/5YRData/acsdt5y2019-b25024.dat> | `ab7038adfe9431c8e8858e039b79c1e36edb35ebaaf0cd0c0f2e93aec05bb994` |
| `census/acsdt5y2019-b25034.dat` | <https://www2.census.gov/programs-surveys/acs/summary_file/2019/prototype/5YRData/acsdt5y2019-b25034.dat> | `8cec3c198082e46091a77016abdfef633a49104d5efe7bbd8be8c69977126aa5` |
| `census/acsdt5y2021-b25001.dat` | <https://www2.census.gov/programs-surveys/acs/summary_file/2021/table-based-SF/data/5YRData/acsdt5y2021-b25001.dat> | `ddc83069353064aee56b4fb58df7bdc04ea9c01307def64028d2aeb9424dcf75` |
| `census/baf2010_BlockAssign_ST39_OH.zip` | <https://www2.census.gov/geo/docs/maps-data/data/baf/BlockAssign_ST39_OH.zip> | `ce28adba9c94f9c66a2672a96b7c331f4b076bc1748c8d1986f679d065be0594` |
| `census/baf2020_BlockAssign_ST39_OH.zip` | <https://www2.census.gov/geo/docs/maps-data/data/baf2020/BlockAssign_ST39_OH.zip> | `c2b0b18a5a5230572e7ca9a73ca3a0bcbab6e2ffb83505230f614cc23641c1c5` |
| `census/cbp18co.zip` | <https://www2.census.gov/programs-surveys/cbp/datasets/2018/cbp18co.zip> | `b0265feea47c08e92d8c344154ca8679ffcac3f8e3d1a5387a5d7fee8133b857` |
| `census/seq2016/20165dc0103000.zip` | <https://www2.census.gov/programs-surveys/acs/summary_file/2016/data/5_year_seq_by_state/DistrictOfColumbia/All_Geographies_Not_Tracts_Block_Groups/20165dc0103000.zip> | `f3d9519ec014e3cc925812190efd35fd304297f8b12a76f0296618beacab4a45` |
| `census/seq2016/20165md0103000.zip` | <https://www2.census.gov/programs-surveys/acs/summary_file/2016/data/5_year_seq_by_state/Maryland/All_Geographies_Not_Tracts_Block_Groups/20165md0103000.zip> | `160105b3f64faafc65926669af104ad74cda420720405ddd41d470742a3ab4ee` |
| `census/seq2016/20165oh0103000.zip` | <https://www2.census.gov/programs-surveys/acs/summary_file/2016/data/5_year_seq_by_state/Ohio/All_Geographies_Not_Tracts_Block_Groups/20165oh0103000.zip> | `3f3df649315ed99a07d1d1a34a3bb92a062b3addd24fa7ff09507e5cd118416b` |
| `census/seq2016/20165pa0103000.zip` | <https://www2.census.gov/programs-surveys/acs/summary_file/2016/data/5_year_seq_by_state/Pennsylvania/All_Geographies_Not_Tracts_Block_Groups/20165pa0103000.zip> | `24801409e4af5e92a08834ef90a8b21143847e7bc7eb491cd5acab07a376142e` |
| `census/seq2016/20165us0103000.zip` | <https://www2.census.gov/programs-surveys/acs/summary_file/2016/data/5_year_seq_by_state/UnitedStates/All_Geographies_Not_Tracts_Block_Groups/20165us0103000.zip> | `6bd39f50497bc9a8019fec0e23116cd388e08a1e6cd01ffbf9ab910f2c311340` |
| `census/seq2016/20165va0103000.zip` | <https://www2.census.gov/programs-surveys/acs/summary_file/2016/data/5_year_seq_by_state/Virginia/All_Geographies_Not_Tracts_Block_Groups/20165va0103000.zip> | `a39671e9b8e522b18081f1d3c212763ec800560fd83737ff15344ba1fb6a1320` |
| `census/seq2016/g20165dc.csv` | <https://www2.census.gov/programs-surveys/acs/summary_file/2016/data/5_year_seq_by_state/DistrictOfColumbia/All_Geographies_Not_Tracts_Block_Groups/g20165dc.csv> | `c8c6b65fbcb95b59e4fe2c6033498325f72f6ae9baad894fdb4f4e2904f84dfa` |
| `census/seq2016/g20165md.csv` | <https://www2.census.gov/programs-surveys/acs/summary_file/2016/data/5_year_seq_by_state/Maryland/All_Geographies_Not_Tracts_Block_Groups/g20165md.csv> | `9984674adbd49f8ad0f8d91049c8a6809f6f345901544e2814cda2df97fcc578` |
| `census/seq2016/g20165oh.csv` | <https://www2.census.gov/programs-surveys/acs/summary_file/2016/data/5_year_seq_by_state/Ohio/All_Geographies_Not_Tracts_Block_Groups/g20165oh.csv> | `14207c57ec55f0e880463fa95e1d1c18dc6af3deb3bd4e69a80a682ba42c3330` |
| `census/seq2016/g20165pa.csv` | <https://www2.census.gov/programs-surveys/acs/summary_file/2016/data/5_year_seq_by_state/Pennsylvania/All_Geographies_Not_Tracts_Block_Groups/g20165pa.csv> | `8c5fc8ade53ef92727954ce3236d5e823ecdb4de22aa5f5b7a7b8c126d89f80e` |
| `census/seq2016/g20165us.csv` | <https://www2.census.gov/programs-surveys/acs/summary_file/2016/data/5_year_seq_by_state/UnitedStates/All_Geographies_Not_Tracts_Block_Groups/g20165us.csv> | `a10ffbef974fc480779b8112a9115ac120682390249a0a6812f93efb8dd68c71` |
| `census/seq2016/g20165va.csv` | <https://www2.census.gov/programs-surveys/acs/summary_file/2016/data/5_year_seq_by_state/Virginia/All_Geographies_Not_Tracts_Block_Groups/g20165va.csv> | `4f97ac538a2a540b1bb7358c33b210728e8b4852f846b03013d45b6b036ff6f4` |
| `census/seq2019/20195dc0111000.zip` | <https://www2.census.gov/programs-surveys/acs/summary_file/2019/data/5_year_seq_by_state/DistrictOfColumbia/All_Geographies_Not_Tracts_Block_Groups/20195dc0111000.zip> | `f4bbe74fbc64f31cd57074afb2ddef0c153197efa35f2a0c1f2a66fca9aff217` |
| `census/seq2019/20195dc0113000.zip` | <https://www2.census.gov/programs-surveys/acs/summary_file/2019/data/5_year_seq_by_state/DistrictOfColumbia/All_Geographies_Not_Tracts_Block_Groups/20195dc0113000.zip> | `d4427f64a8bb189c032d75c5ea420a4196d771d70f1e19621f9e221e7e5c21f3` |
| `census/seq2019/20195md0111000.zip` | <https://www2.census.gov/programs-surveys/acs/summary_file/2019/data/5_year_seq_by_state/Maryland/All_Geographies_Not_Tracts_Block_Groups/20195md0111000.zip> | `cc6542a48ea4d4e53bed196951baf5941c7a8d3ee6bbdbee88e8ca3853b5cf6f` |
| `census/seq2019/20195md0113000.zip` | <https://www2.census.gov/programs-surveys/acs/summary_file/2019/data/5_year_seq_by_state/Maryland/All_Geographies_Not_Tracts_Block_Groups/20195md0113000.zip> | `37aa66e536488cd6c1c71119184b94137baf5c5d81efb7c0193b01b0ed82d24e` |
| `census/seq2019/20195oh0111000.zip` | <https://www2.census.gov/programs-surveys/acs/summary_file/2019/data/5_year_seq_by_state/Ohio/All_Geographies_Not_Tracts_Block_Groups/20195oh0111000.zip> | `14a904b73c862f8624e5276f3cf077be6d0c1eeeebae20ddff5be7f68a14b68a` |
| `census/seq2019/20195oh0113000.zip` | <https://www2.census.gov/programs-surveys/acs/summary_file/2019/data/5_year_seq_by_state/Ohio/All_Geographies_Not_Tracts_Block_Groups/20195oh0113000.zip> | `d223af6f532df90330a60030efa1961124f1fb4b13a4c44eba4548f7aab567df` |
| `census/seq2019/20195pa0111000.zip` | <https://www2.census.gov/programs-surveys/acs/summary_file/2019/data/5_year_seq_by_state/Pennsylvania/All_Geographies_Not_Tracts_Block_Groups/20195pa0111000.zip> | `94aadbeac209f9edeccd508931db9547b2c1becaba10630291ad34f63f625187` |
| `census/seq2019/20195pa0113000.zip` | <https://www2.census.gov/programs-surveys/acs/summary_file/2019/data/5_year_seq_by_state/Pennsylvania/All_Geographies_Not_Tracts_Block_Groups/20195pa0113000.zip> | `640be333f1cb817bff7169bb210b326d83e422231f4f709cdab39836251d8241` |
| `census/seq2019/20195va0111000.zip` | <https://www2.census.gov/programs-surveys/acs/summary_file/2019/data/5_year_seq_by_state/Virginia/All_Geographies_Not_Tracts_Block_Groups/20195va0111000.zip> | `256b84d9717e874716e14d2a30e22dcdc2be47f90d35e95bb86affef7c634392` |
| `census/seq2019/20195va0113000.zip` | <https://www2.census.gov/programs-surveys/acs/summary_file/2019/data/5_year_seq_by_state/Virginia/All_Geographies_Not_Tracts_Block_Groups/20195va0113000.zip> | `86aa35f64e0961c4f42c8651e8c0cccf8799267f535f1b8117bf8decfbe9ac80` |
| `census/seq2019/g20195dc.csv` | <https://www2.census.gov/programs-surveys/acs/summary_file/2019/data/5_year_seq_by_state/DistrictOfColumbia/All_Geographies_Not_Tracts_Block_Groups/g20195dc.csv> | `1b4db57c93d806e6043fb01d78fe3b18074eec0007c1e2c57fa926f987aa7014` |
| `census/seq2019/g20195md.csv` | <https://www2.census.gov/programs-surveys/acs/summary_file/2019/data/5_year_seq_by_state/Maryland/All_Geographies_Not_Tracts_Block_Groups/g20195md.csv> | `19fbadf7eac72138408086239c35316e7260913826f077b7c57ceb2f9ef39e64` |
| `census/seq2019/g20195oh.csv` | <https://www2.census.gov/programs-surveys/acs/summary_file/2019/data/5_year_seq_by_state/Ohio/All_Geographies_Not_Tracts_Block_Groups/g20195oh.csv> | `0bdd69654bb717430c4cd0454ad1267e59913f1dc2a496ffae5c7558c93b84cc` |
| `census/seq2019/g20195pa.csv` | <https://www2.census.gov/programs-surveys/acs/summary_file/2019/data/5_year_seq_by_state/Pennsylvania/All_Geographies_Not_Tracts_Block_Groups/g20195pa.csv> | `32facbbe7301a494e5ea00d3c49aea84e5d012ebd7379de3fb186281ecbfa386` |
| `census/seq2019/g20195va.csv` | <https://www2.census.gov/programs-surveys/acs/summary_file/2019/data/5_year_seq_by_state/Virginia/All_Geographies_Not_Tracts_Block_Groups/g20195va.csv> | `5280a76aa6ec40555a1b132e4c1e828bc3e4e2fb302ef620b1a88b82f43b0abd` |
| `census/tab20_tract20_tract10_natl.txt` | <https://www2.census.gov/geo/docs/maps-data/data/rel2020/tract/tab20_tract20_tract10_natl.txt> | `3c2ea8e13bf359349cc6ee042980e539d0a8032328ce8c5ae10679b9000e3d17` |
| `cleveland_tracts.csv` | made by `scripts/outside_checks.py --write-tracts` | `666ed1abfe6e93b0a016a3ced43a539e4ca9a6f8a2d3b351042f9aa91dd1c211` |
| `eia/Complete_SEDS.csv` | <https://www.eia.gov/state/seds/CDF/Complete_SEDS.csv> | `f541facb1d1ab1cdb1ca564700c1a27fa09e0a153f5be16341582198d143e654` |
| `eia/SEDS_Codes_and_Descriptions.xlsx` | <https://www.eia.gov/state/seds/CDF/Codes_and_Descriptions.xlsx> | `c34324b0ae9c793b45261a1377a2d4fb1ad002d27b54195329bed6514897169f` |
| `eia/cbecs2018_b1.xlsx` | <https://www.eia.gov/consumption/commercial/data/2018/bc/xls/b1.xlsx> | `5a13da299bf37ede1f9e81d8958632e6cb53b0f8a67ddf90f662d6bbdd83686f` |
| `eia/cbecs2018_b4.xlsx` | <https://www.eia.gov/consumption/commercial/data/2018/bc/xls/b4.xlsx> | `f7f0df8caca0218e4ef49f229422b0a65cbf6ab2b128dd73ad2099ed5ac8bcf1` |
| `eia/cbecs2018_b5.xlsx` | <https://www.eia.gov/consumption/commercial/data/2018/bc/xls/b5.xlsx> | `25656d04d0ed0f2d87c057264151c4b79774118e89493e0492a91a90856c3caa` |
| `eia/cbecs2018_b6.xlsx` | <https://www.eia.gov/consumption/commercial/data/2018/bc/xls/b6.xlsx> | `eef231b1b1d288feb0c84d8e3656ecb74f125e906d6b20f88f75568f3862e7f2` |
| `eia/cbecs2018_c1.xlsx` | <https://www.eia.gov/consumption/commercial/data/2018/ce/xls/c1.xlsx> | `f93e6ef1757d5a3cbeabae51a4fdea665f3d34bea74a1e826f3cb8faf3acd3f1` |
| `eia/cbecs2018_c17.xlsx` | <https://www.eia.gov/consumption/commercial/data/2018/ce/xls/c17.xlsx> | `d881e15795d9a764477be96dbead23fc22b2fcc4f6a9643e6a604e39a1eb49cd` |
| `eia/cbecs2018_c18.xlsx` | <https://www.eia.gov/consumption/commercial/data/2018/ce/xls/c18.xlsx> | `79c6bf4aa97eb34d344428c711c1fc80a1fe9139848511c9df53fa8ef6e28241` |
| `eia/docs/cbecs_building_types.html` | <https://www.eia.gov/consumption/commercial/building-type-definitions.php> | `7bcf4535abcd0fdc7e714caacb3653bd20077c7d8423e0b4c1913dfdf02e7101` |
| `eia/docs/cbecs_terminology.html` | <https://www.eia.gov/consumption/commercial/terminology.php> | `5ce3c378deeff711e736824b7f906ba25c0c6f6f9ab5cbf08bae6cbd015f13ec` |
| `eia/docs/eia861_instructions.pdf` | <https://www.eia.gov/survey/form/eia_861/instructions.pdf> | `578f107c7cdd1b57d3fb75792fdaa03fa8830ffe0e2babad9b18378c69d5036f` |
| `eia/docs/eia_copyrights_reuse.html` | <https://www.eia.gov/about/copyrights_reuse.php> | `1a78c6ed1cefa36869456afc47b7bf00e93824ce200934268e389fa2deb18822` |
| `eia/docs/glossary_C.html` | <https://www.eia.gov/tools/glossary/index.php?id=C> | `4e9d516c2804457bef7b561c9b53c3d0a32232bd747e483061f19d400bab8435` |
| `eia/docs/glossary_R.html` | <https://www.eia.gov/tools/glossary/index.php?id=R> | `722cb9e1d8cae4ba4e2e5d997d3c6ff0fd71fa1b5495d763cdd54d70e59d2d77` |
| `eia/docs/seds_use_elec.pdf` | <https://www.eia.gov/state/seds/sep_use/notes/use_elec.pdf> | `c5bd1f13f6b3bd3a96e076857485a657b1296096164ff61d53d4a5fbdbe7d8eb` |
| `eia/docs/seds_use_intro.pdf` | <https://www.eia.gov/state/seds/sep_use/notes/use_intro.pdf> | `0233beeddc7abdec677d7f1ee3a7817d569310b75ce4d6c800b0b7dbdcd7372d` |
| `eia/docs/seds_use_petrol.pdf` | <https://www.eia.gov/state/seds/sep_use/notes/use_petrol.pdf> | `8aa66c13aace6fe9803e26fed9aba9d85e64ddf9e4a1fb309f9e4f6579742829` |
| `eia/docs/seds_use_renew.pdf` | <https://www.eia.gov/state/seds/sep_use/notes/use_renew.pdf> | `2fb5e29c4da34f9c5e5f78abc65ccf02b9c3c408bede4f735a0600fa74dd8596` |
| `eia/ng_n3010dc2a.htm` | <https://www.eia.gov/dnav/ng/hist/n3010dc2a.htm> | `be321cb78945ecf7fd35971784bda9081eaa4916498bc9ad027b06f360be21b4` |
| `eia/ng_n3010md2a.htm` | <https://www.eia.gov/dnav/ng/hist/n3010md2a.htm> | `feb0114e87acc943976521b269dae9a4bda56e13ed8c42b57a1ec75970ddd4a2` |
| `eia/ng_n3010oh2a.htm` | <https://www.eia.gov/dnav/ng/hist/n3010oh2a.htm> | `b99bcb6f186c4f876ca3044950b5f895f589e769f83d8766c97337d61c0bfebc` |
| `eia/ng_n3010pa2a.htm` | <https://www.eia.gov/dnav/ng/hist/n3010pa2a.htm> | `bf0c919488275e4f2f58354c4ef4679ea27870b3c322f1a5dd52a2a5fe359ee4` |
| `eia/ng_n3010va2a.htm` | <https://www.eia.gov/dnav/ng/hist/n3010va2a.htm> | `74cd38ceea81bcaef020ccfb32bb6b458e4a360a6a1cec4c7a3e6c4d2fc4b8aa` |
| `eia/ng_n3020dc2a.htm` | <https://www.eia.gov/dnav/ng/hist/n3020dc2a.htm> | `0309fca7113334d8a7f676a5639964fee5eb10fba3625d54ff735a924cb4792a` |
| `eia/ng_n3020md2a.htm` | <https://www.eia.gov/dnav/ng/hist/n3020md2a.htm> | `9cf04f282b3be4cd05d01882d8cd56607133611bc80feb4033f69f607140aa71` |
| `eia/ng_n3020oh2a.htm` | <https://www.eia.gov/dnav/ng/hist/n3020oh2a.htm> | `91beb8df640b014227ef3577973d08499cb49b8febd492821cad43a6b0720e21` |
| `eia/ng_n3020pa2a.htm` | <https://www.eia.gov/dnav/ng/hist/n3020pa2a.htm> | `491696a9e48696709f3c200ddda7c62d0a6c36f0e14cd603f24e188f570aae4c` |
| `eia/ng_n3020va2a.htm` | <https://www.eia.gov/dnav/ng/hist/n3020va2a.htm> | `d8c8e9d06f0b7f9ab2e89e292946835fb3f4e39c3658b9b0c50be74884f52115` |
| `eia/recs2020_ce2.1.xlsx` | <https://www.eia.gov/consumption/residential/data/2020/c%26e/xls/ce2.1.xlsx> | `14c8a8c29b419eae27a477347cf70569720544ce51d441e391f4e97d540ef7ff` |
| `eia/recs2020_state_ce2.1.xlsx` | <https://www.eia.gov/consumption/residential/data/2020/state/xls/ce2.1.st.xlsx> | `c896d660cc99ee8f42e2446675cb0d5f490b3a9b87fcb9f609c5c5d74caaf9eb` |
| `eia/sales_annual_a.xlsx` | <https://www.eia.gov/electricity/data/state/sales_annual_a.xlsx> | `9b8c4dd49ec3f869ecd1a96dc6837b151d626136e32b8ebe5f49da484556b637` |

Correction, 2026-12-28: the tract-list command now needs `--census-place` and names its last column `in_place`, not `in_cleveland`. A list made again has the same rows as the one recorded above, but not the same checksum.
