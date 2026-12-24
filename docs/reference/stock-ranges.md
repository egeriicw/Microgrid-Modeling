# What the ranges on stock figures mean, and how they are made

Every stock figure (`python -m microgrid.stock`) can carry a range, such as "5,946 to 6,381 GWh". It answers one question:
**how much could this figure move if NREL had happened to simulate other buildings?** It does not say how accurate the
figure is. Errors in the simulations, the weights and the source data are not in it and may be larger.

## The idea

NREL does not simulate every building. It simulates a limited number of **models** (example buildings) and lets each one
stand for many real ones. Other models would have given a slightly different answer. We cannot ask NREL to start again,
so we imitate it with **resampling**: draw as many models as there are, at random, from the ones we have, where one model
may be drawn twice and another not at all; work out the figure again; repeat 2,000 times. The range runs from the 5th to
the 95th percentile: 5% of the repeats lie below it and 5% above.

What may be drawn has to match how NREL chose. The two NREL products differ, so there are two methods.

## Homes (ResStock): whole models

Every model stands for the same number of homes. Any model may replace any other. A total home count cannot move, so it
is printed as "fixed by NREL's weights (no sampling range)".

## Commercial buildings (ComStock): models within groups, floor area held fixed

NREL worked in two steps:

1. It set the **floor area** first, for each census tract, building type and size range. We call one such combination an
   **allocation**.
2. It then filled each building's floor area with three models, a third each, drawn from a pool. An allocation with several
   buildings holds several such sets. The pool has models of the same **sampling region** (a group of places with a similar
   climate), building type and size range. We call the pool a **stratum**.

So floor area was never left to chance, and a warehouse could never have taken the place of an office. The method follows
that: each model is replaced only by one of its own stratum, and every allocation keeps its floor area.

**Example.** One allocation has 300 ft2, shared by three models that use 1, 2 and 6 kWh per ft2. The figure is
100 x 1 + 100 x 2 + 100 x 6 = 900 kWh. One repeat may draw the first model twice and the second once:
100 x 1 + 100 x 1 + 100 x 2 = 400 kWh. The floor area is 300 ft2 every time.

| Figure | What its range shows |
|---|---|
| Floor area, all buildings or by building use | Nothing: "fixed by NREL's allocation (no sampling range)". That does not mean it is certain |
| Energy totals | Only how energy use per ft2 differs between models |
| Number of buildings | Only the mix of model sizes: the same area holds more small buildings than large ones |
| Energy per ft2 by building use | About the same as with whole models |

Resampling whole models would treat floor area as chance. For electricity totals that gives ranges about 2 to 4 times
wider (District of Columbia: plus or minus 12% instead of 3.5%).

**What NREL's code shows.** The independent review read NREL's published weighting code (`comstock_apportionment.py` and
`comstock.py` in github.com/NREL/ComStock, branch `main`, read 2026-12-24):

1. The stock is a list of buildings, each with a tract, type, size range and floor area.
2. Each building is copied three times. Each copy draws a heating fuel, with chances by county and building type, and then
   an HVAC system (heating, ventilation and cooling), with chances by type, size range, fuel and census division.
3. Each copy draws one model at random from those of the same region, type, size range, fuel and HVAC system.
4. The model's weight is the building's floor area, divided by the model's floor area and by three. A national factor per
   building type follows.

The files agree with this in every respect tested. That release 3 was made with this version of the code is **not
confirmed**. Details: `docs/validation/s1-5b-strata-review.md`, section 2.

## Shares

A **share of the count** or a **share of a total** (floor area, electricity, gas) is a group's part of all groups together.
It is worked out inside each repeat, so its range is not a mix of two separate ranges. For ComStock, a building use's share
of floor area is fixed, like the floor area itself, and is printed so. The share of a vintage, a heating fuel or a heating
system does vary, because these come with the model that was drawn.

## Part of a state

- **By place** (a county, a list of tracts): the pools are formed from the rows of the place, and its floor area is held.
- **By a property of the model** (a vintage, a heating fuel): the pools are formed first, from all rows of the place, and the
  other rows are then left out of the sums. So the 1970s alone have the same range as the 1970s in a breakdown by vintage.
  Their floor area is not fixed, because a vintage comes with the model that was drawn.

`StockTable.subset` tells the two apart. A selection that keeps every row of a place or none is by place; one that keeps
every row of a model or none is by a property of the model. If it is neither or could be both, the figures are shown with
"no range: it is not known whether rows were left out by place or by a property of the models". Choose the place first
and the property in a second step, or name the kind (`kind="place"` or `kind="model"`; one that does not fit is refused).

For homes (ResStock) there are no pools, and a subset resamples the models it has, as before. A total count of homes is
then fixed in a subset but varies for the same group in a breakdown.

## Warnings printed beside a figure

- **"no range: fewer than 30 models"**: too few models to judge.
- **"no range: floor area or NREL's sampling fields are missing in some rows"**: ComStock pools cannot be formed.
- **"no range: it cannot be worked out in every repeat"**: some repeats would divide by zero. In the files this is
  "undefined in some resamples".
- **"carried by few models"**: fewer than 15 equally large models would be as concentrated. One model matters a lot. A
  figure of exactly 0 is not marked.
- **"too narrow: about x% of its variation is missing (groups of 3 models or fewer)"**: in a stratum with only one model
  there is nothing to swap, so its part of the figure cannot move. A stratum of two shows half of its variation, one of
  three shows two thirds. So we add up

  > S = share on strata of 1 + 1/2 of the share on strata of 2 + 1/3 of the share on strata of 3

  and mark a figure when S is above 10%. The range is then too narrow by 1 - sqrt(1 - S): about 5% at 10%, 11% at 20%, 29%
  at 50%, if the models are equally large. Change the limit with `--max-single-model-share`. In files, S is the column
  `single_model_share`, a name kept from when only single models counted.

  *Example.* 100 of 400 ft2 rest on a stratum of one model and 300 on a stratum of three: S = 25% + 75%/3 = 50%.
- **Too wide, by heating fuel or heating system**: a note under the figures. In files, the column `range_too_wide` marks
  the figures it holds for.

## Known limits

- **By heating fuel or heating system, ComStock ranges are too wide,** often by 1.5 to 3 times: NREL set the chance of each
  fuel by county, and this method does not know that. It treats the fuel as chance alone. Not every such range is too wide:
  in the review's simulations, those for gas used in buildings heated by propane or district heat were too narrow in some
  places.
- **Counts by building use can be too narrow.** Ranges on the number of buildings and on energy per building miss the true
  value too often for some building types, above all retail and lodging: a few small models stand for very many buildings
  and are easily missed. In the review's simulations, ranges meant to hold the true value 90% of the time held it 66% of the
  time for the number of retail buildings in DC, the lowest case. Totals and energy per ft2 by building use held it 81% of
  the time or more. These counts carry no mark of their own.
- **Every place uses regional models, whole states too.** Models come from a region that can be larger than the place, and
  many were simulated elsewhere: only 41% of DC's floor area rests on models simulated in DC. They are weighted to the
  place's floor area, not simulated for local weather or construction. No range shows this.
- **NREL's method is read from its published code and agrees with its files.** NREL's pool also separates heating fuel and
  HVAC system; this method does not. The evidence is in `docs/validation/s1-5-uncertainty-review.md`, section 1, and
  `docs/validation/s1-5b-strata-review.md`, sections 2 to 4.
- **A subset by fuel together with another property, in one selection,** gets the right range but not the "too wide" note.
  Select the fuel in a step of its own.

Where it is in the code: `src/microgrid/stock/design.py` states which method a product gets, and `summary.py` applies it.
