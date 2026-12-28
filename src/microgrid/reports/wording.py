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
WARNED = (
    "[warning 1]: the figure has a known problem, or part of what it covers has. The number is that of the warning "
    "below."
)
STATE_WARNED = (
    "[state warning]: the figure is a total for the whole state, or worked out from one, and that includes a place "
    "with a known problem. The note under the table says which."
)
SALES_INCLUDE_WARNED = (
    "NREL's totals marked [{mark}] are for all of {state}. They are marked because they include {where}, whose "
    "{sector} figures have a known problem ({evidence}). How much that shifts the total of {state} is not known. "
)
NOT_THIS_PLACE = "The mark does not concern the figures of {place} itself."
WARNED_HEADLINE = (
    "WARNING: some figures in this report have a known problem. They are marked, such as [warning 1]. See the warnings "
    "in section 2 before you use them."
)
SUMMARY = (
    "This report describes the buildings of {name} and the electricity and gas they use in a year: its homes, and the "
    "kinds of commercial building that NREL models. The energy figures come from computer models of buildings, not "
    "from meters. Read section 2 before using any of them."
)
ONE_FUEL = (
    "The energy in this table is electricity only. The buildings also use gas and other fuels: see the tables of "
    "energy by fuel in sections 3 and 4."
)
TWO_FUELS = (
    "The energy in this table is electricity and gas only, which is not all the energy the buildings use. Other fuels "
    "are in the table of energy by fuel in this section."
)
OTHER_FUELS = (
    "Except in two tables, only electricity and gas are given. Fuel oil, propane, and heating or cooling bought from a "
    "district plant are left out, so those figures are not all the energy the buildings use. The two tables, energy by "
    "fuel in sections 3 and 4, give each fuel's total. Wood is missing from the whole report: NREL gives no energy for "
    "homes heated with wood."
)
FUELS_HOMES = (
    "NREL gives no energy for wood, for the fuels it calls other, or for heat that homes buy from a district plant. So "
    "All fuels is too low where homes use them."
)
ALL_FUELS = "All fuels is NREL's own total of the fuels it gives, not a sum made for this report."
HOMES_BEHIND_ENERGY = (
    "Home electricity is for NREL's count of homes ({n}), not the census count. Do not divide one by the other; energy "
    "per home is beside it, and in section 3."
)
COUNTS_TOO_NARROW = "The ranges on Buildings can be much too narrow, above all for retail and lodging. "
COMPARE_BY_AREA = "Use floor area to compare sizes."
COMPARE_BY_WARNED_AREA = (
    "Floor area is the better way to compare sizes, but here there is a warning about it ({which})."
)
# Notes of ``stock`` about something this report does not show: a column of its own table, and the floor area of homes.
NOT_ABOUT_THE_REPORT = {
    "homes": ("Models carrying the figure:", "floor_area is a representative value"),
    "commercial": ("Models carrying the figure:",),
}
# In the ontology's definition of a heat pump, but advice to a programmer.
NOT_FOR_READERS = " Use annual_energy by fuel to tell them apart."
WORDS = (
    "Model: one example building or home that NREL simulated.",
    "Weight: how many real homes or buildings a model stands for.",
    "kWh: kilowatt-hour, a unit of energy. One GWh (gigawatt-hour) is a million kWh. Gas is given in the same unit.",
    "To compare gas with a bill: one therm is about 29.3 kWh.",
    "Multifamily 2 to 4: a building of two to four homes. Multifamily 5 plus: five or more.",
    "ft2: square feet.",
    "amy2018: NREL's name for the actual weather of 2018.",
    "Census tract: a small area of a few thousand people.",
)
_GAP = (
    "NREL's totals do not match what utilities sold. For 2018 this project compared whole-state totals with federal "
    "figures for DC, Maryland, Ohio, Pennsylvania and Virginia. In all five, homes use more electricity in the model "
    "than utilities sold, and commercial buildings use less electricity and less gas. Home gas use is too high in "
    "some states and too low in others. The commercial gap comes mostly from kinds of building that ComStock leaves "
    "out, except in Maryland. "
)
GAP_CHECKED = _GAP + (
    f"The ratios for {{state}} are in {OUTSIDE_CHECKS}, section 1. No such comparison was made for a city or county "
    "within a state."
)
GAP_TABLE = _GAP + (
    f"The table gives the figures for {{state}}. What is known of the reasons, and what is not, is in {OUTSIDE_CHECKS}."
)
# The lowest and highest ratios of the table in section 1 of OUTSIDE_CHECKS; a test compares them.
_GAP_ELSEWHERE = (
    "In the five states where it did (DC, Maryland, Ohio, Pennsylvania and Virginia), the two do not match. Homes use "
    "12 to 22% more electricity in the model than utilities sold them. Their gas use is anywhere from 29% too low to "
    "13% too high. Commercial buildings use 20 to 46% less electricity and 47 to 74% less gas. That is mostly because "
    "ComStock leaves out some kinds of building, except in Maryland. The gaps for {state} may differ. "
    f"See {OUTSIDE_CHECKS}, section 1."
)
GAP_NOT_CHECKED = "This project has not compared NREL's totals for {state} with what utilities sold. " + _GAP_ELSEWHERE
GAP_TABLE_NOT_CHECKED = (
    "The table sets NREL's totals for {state} beside what utilities sold. This project has not examined the figures "
    "for {state}. " + _GAP_ELSEWHERE
)
STRATA = (
    "A stratum (plural strata) is the pool that a model was chosen from: models of the same group of places with a "
    "similar climate, building type and size range. For the ranges, each model is exchanged only for one of its own "
    "stratum."
)
NO_PLACE_SALES = (
    "No such comparison exists for {place}, because the sales figures are for whole states. The table is about all of "
    "{state}. Do not apply its shares to {place}."
)
SALES_DIVISION = (
    "The share is NREL's total divided by utility sales; 100% would be a match. That division is the only calculation "
    "this report adds here. Sales are from the US Energy Information Administration (EIA). It gives gas in cubic feet, "
    "converted here to kWh with its own heat content for the state and year. Totals here are rounded to three "
    "digits and have no ranges."
)
SALES_EXPECTED = (
    "The share expected of ComStock is what it would reach if it were exact for the kinds of building it covers. It is "
    "below 100% because federal commercial sales include other kinds of building, and uses such as street lighting. It "
    "is a national average, so a difference from it of less than about {noise} of its size means nothing ({evidence})."
)
SALES_NOT_SCALED = "NREL's totals in this table are its own, before any scaling to the census count of homes."
COMSTOCK_COVERAGE = (
    "ComStock covers only some kinds of commercial building. It has no churches, theatres, police stations, repair "
    "shops, stand-alone laboratories or vacant buildings, so the real totals of a place include buildings that are "
    f"not here ({OUTSIDE_CHECKS}, section 8)."
)
AREA_LEADS = "Floor area is the more reliable measure of size. "
WARNED_AREA_LEADS = (
    "Floor area is usually a more reliable measure of size than the building count, but here there is a warning "
    "about it ({which}, above), so read both with care. "
)
HOW_AREA_WAS_SET = (
    "NREL set it first for each census tract, building type and size, and then chose models to fill it. Read the "
    "building count with caution: the same floor area can be many small buildings or a few large ones, and its range "
    "shows only that."
)
CENSUS_COUNT = (
    "The number of homes is the census's count (American Community Survey, {period}), a survey estimate that includes "
    "homes nobody lives in. NREL's own count is beside it. NREL shares out a national total by an older survey, so its "
    "count can be several percent off for a place. The census count depends on the survey years chosen: DC has 315,176 "
    "homes in 2015-2019 and 344,306 in 2017-2021."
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
