"""How NREL drew each product's sample, where that decides what a range can mean.

The one place where a fact about a product's sample is declared. It belongs beside ``basis`` in the ontology, but the
ontology's file format has no key for it. Evidence: docs/validation/s1-5-uncertainty-review.md, section 1, and
docs/validation/s1-5b-strata-review.md, sections 2 to 4, which read NREL's published code. That the release in use was
made with that code is not confirmed.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class SampleDesign:
    """``floor_area_allocated``: each allocation got its floor area in advance, and models were then chosen to fill it.
    Ranges then resample models within strata and hold floor area fixed (``summary.py``). Otherwise whole models are
    resampled.

    ``strata``: fields of the source files that name the pool a model was chosen from. They are carried into the stock
    table under their own names, unchanged; they are not ontology concepts.
    ``allocation``: columns of the stock table that together name one allocation, the smallest unit whose floor area is
    known to be fixed.
    ``notes`` are for the reader of every summary of the product, and so is ``regional_note``, on where models are from.
    ``too_wide_by``: concepts that NREL steered and the method takes for chance, so that ranges of their groups are too
    wide. ``too_wide_note`` says so to the reader of a summary by one of them.
    """

    floor_area_allocated: bool = False
    strata: tuple[str, ...] = ()
    allocation: tuple[str, ...] = ()
    notes: tuple[str, ...] = ()
    regional_note: str = ""
    too_wide_by: tuple[str, ...] = ()
    too_wide_note: str = ""


SAMPLE_DESIGNS: dict[str, SampleDesign] = {
    "resstock": SampleDesign(),
    "comstock": SampleDesign(
        floor_area_allocated=True,
        strata=("in.sampling_region_id", "in.comstock_building_type", "in.size_bin_id"),
        allocation=("location_tract", "in.comstock_building_type", "in.size_bin_id"),
        notes=(
            "ComStock: NREL starts from the floor area of the buildings in each census tract and fills it with models "
            "of the same region, building type and size. So floor area does not depend on which models were drawn and "
            "has no sampling range; it can still be wrong. The number of buildings does depend on it: the same floor "
            "area is many small buildings or a few large ones.",
            "Ranges on the number of buildings and on energy per building can be too narrow for some building types, "
            "above all retail and lodging: a few small models stand for very many buildings and are easily missed. In "
            "simulations, ranges meant to hold the true value 90% of the time held the number of retail buildings in "
            "DC 66% of the time.",
        ),
        regional_note=(
            "Models come from a region that can be larger than this place, and many were simulated elsewhere. They are "
            "weighted to this place's floor area, not simulated for local weather or construction."
        ),
        too_wide_by=("heating_fuel", "heating_system"),
        too_wide_note=(
            "Ranges by heating fuel or heating system are too wide, often by 1.5 to 3 times: NREL set the chance of "
            "each fuel by county, and this method does not know that."
        ),
    ),
}
