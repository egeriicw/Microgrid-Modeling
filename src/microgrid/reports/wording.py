"""The fixed texts of the stock report. Each claim is from docs/reference/stock-ranges.md, docs/reference/ontology.md or
docs/validation/s1-6-outside-checks.md; add none that is not.
"""

from __future__ import annotations

OUTSIDE_CHECKS = "docs/validation/s1-6-outside-checks.md"
CHECKED_STATES = ("DC", "MD", "OH", "PA", "VA")  # the states that OUTSIDE_CHECKS compares with outside figures

WHAT_THE_NUMBERS_ARE = (
    "The energy figures are modelled, not metered. NREL, a US national laboratory, simulated example buildings for the "
    "weather of 2018 and let each one stand for many real ones. ResStock is its table of homes, ComStock its table of "
    "commercial buildings. No figure here is a reading from a meter or a utility bill."
)
WHAT_A_RANGE_MEANS = (
    "A figure such as 6,160 (5,950 to 6,380) has a range in brackets. The range answers one question: how much could "
    "this figure move if NREL had happened to simulate other buildings? Of many repeats of the calculation with other "
    "draws of buildings, 5% lie below the range and 5% above it. It does not say how accurate the figure is. Errors in "
    "the simulations, the weights and the source data are not in it and may be larger."
)
MARKS = (
    "(no range): too few models to judge, or no range could be worked out. The reason is in section 6.",
    "(fixed): NREL set this in advance, so it has no sampling range. That does not mean that it is certain.",
    "[few models]: a few models carry this figure, so one model matters a lot.",
    "[too narrow]: part of the figure rests on models that had no other, or only one or two others, to be exchanged "
    "with, so the true range is wider than the one shown.",
)
WORDS = (
    "Model: one example building or home that NREL simulated.",
    "Weight: how many real homes or buildings a model stands for.",
    "kWh: kilowatt-hour, a unit of energy. One GWh (gigawatt-hour) is a million kWh. Gas is given in the same unit.",
    "ft2: square feet.",
    "amy2018: NREL's name for the actual weather of 2018.",
    "Census tract: a small area of a few thousand people.",
)
GAP_CHECKED = (
    "NREL's totals do not match what utilities sold. For 2018 this project compared whole-state totals with federal "
    "figures for DC, Maryland, Ohio, Pennsylvania and Virginia. In all five, homes use more electricity in the model "
    "than utilities sold, and commercial buildings use less electricity and less gas. Home gas use is too high in "
    "some states and too low in others. The commercial gap comes mostly from kinds of building that ComStock leaves "
    f"out, except in Maryland. The ratios for {{state}} are in {OUTSIDE_CHECKS}, section 1. No such "
    "comparison was made for a city or county within a state."
)
GAP_NOT_CHECKED = (
    "This project has not compared NREL's totals for {state} with what utilities sold. In the five states where it "
    f"did, they do not match: see {OUTSIDE_CHECKS}, section 1."
)
COMSTOCK_COVERAGE = (
    "ComStock covers only some kinds of commercial building. It has no churches, theatres, police stations, repair "
    "shops, stand-alone laboratories or vacant buildings, so the real totals of a place include buildings that are "
    f"not here ({OUTSIDE_CHECKS}, section 8)."
)
FLOOR_AREA_LEADS = (
    "Floor area is the more reliable measure of size. NREL set it first for each census tract, building type and size, "
    "and then chose models to fill it. Read the building count with caution: the same floor area can be many small "
    "buildings or a few large ones, and its range shows only that."
)
CENSUS_COUNT = (
    "The number of homes is the census's count (American Community Survey, {period}), a survey estimate that includes "
    "homes nobody lives in. NREL's own count is beside it. NREL shares out a national total by an older survey, so its "
    "count can be several percent off for a place."
)
NOT_SCALED = (
    "The energy totals below are NREL's, for NREL's count of homes. They are not rescaled to the census count. Shares "
    "and energy per home do not depend on the count."
)
PER_HOME = "Energy per home is an average over all homes, including those nobody lives in."
SCALED = (
    "SCALED: the energy totals in this table and their ranges are NREL's multiplied by {factor}, the census count of "
    "homes divided by NREL's. The scaling adds no information about how much energy each home uses."
)
