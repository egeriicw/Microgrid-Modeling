"""How NREL drew each product's sample, where that decides what a range can mean.

The one place where a fact about a product's sample is declared. It belongs beside ``basis`` in the ontology, but the
ontology's file format has no key for it. Evidence: docs/validation/s1-5-uncertainty-review.md, section 1.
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
    known to be fixed. ``note`` tells the reader about the design, ``subset_note`` about part of a table.
    """

    floor_area_allocated: bool = False
    strata: tuple[str, ...] = ()
    allocation: tuple[str, ...] = ()
    note: str = ""
    subset_note: str = ""


SAMPLE_DESIGNS: dict[str, SampleDesign] = {
    "resstock": SampleDesign(),
    "comstock": SampleDesign(
        floor_area_allocated=True,
        strata=("in.sampling_region_id", "in.comstock_building_type", "in.size_bin_id"),
        allocation=("location_tract", "in.comstock_building_type", "in.size_bin_id"),
        note=(
            "ComStock: NREL's files show floor area set in advance for each census tract, building type and size, so "
            "floor area is held fixed and models are resampled only within the same sampling region, building type and "
            "size (a stratum). A floor area that is fixed has no sampling range; that does not mean it is certain. The "
            "count of buildings varies only through the mix of model sizes."
        ),
        subset_note=(
            "Regional models weighted to this place's floor area; not simulated for local weather or construction."
        ),
    ),
}
