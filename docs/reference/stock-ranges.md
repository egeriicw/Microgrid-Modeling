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

NREL's files show that it worked in two steps:

1. It set the **floor area** first, for each census tract, building type and size range. We call one such combination an
   **allocation**.
2. It then chose models to fill that floor area, usually three, which share it equally. They come from a pool of models of
   the same **sampling region** (a group of places with a similar climate), building type and size range. We call the
   pool a **stratum**.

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

## Warnings printed beside a figure

- **"no range: fewer than 30 models"**: too few models to judge.
- **"carried by few models"**: fewer than 15 equally large models would be as concentrated. One model matters a lot.
- **"too narrow: x% rests on single models"**: in a stratum with only one model there is nothing to swap, so its part of
  the figure cannot move and the range is too narrow. Every ComStock summary states the share. A figure is marked above
  10%, where the range is about 5% too narrow (at 20% it is 11%, at 50% 29%, if the models are equally large). Change the
  limit with `--max-single-model-share`.

## Known limits

- **By heating fuel, ComStock ranges are too wide.** The files suggest that NREL also steered which fuels are used in each
  county. The method treats the fuel as chance, so the floor area and energy of, for example, electrically heated
  buildings get wider ranges than they should.
- **A city or county uses regional models.** They are weighted to the place's floor area but not simulated for its weather
  or construction. No range shows this.
- **A stratum with two or three models** also gives a range that is somewhat too narrow; only single models are counted.
- **NREL's method is read from its files,** not from its documentation. The evidence is in
  `docs/validation/s1-5-uncertainty-review.md`, section 1.

Where it is in the code: `src/microgrid/stock/design.py` states which method a product gets, and `summary.py` applies it.
