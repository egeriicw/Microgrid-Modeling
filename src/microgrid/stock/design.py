"""How NREL drew each product's sample, where that decides what a range can mean.

The one place where a fact about a product's sample is declared. It belongs beside ``basis`` in the ontology, but the
ontology's file format has no key for it. Evidence: docs/validation/s1-5-uncertainty-review.md, section 1.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class SampleDesign:
    """``totals_fixed_by_design``: the totals were allocated before models were drawn, so resampling models overstates
    how far chance could move a count, a floor area or an energy total. ``note`` tells the reader.

    ``source_fields``: fields of the source files that say which allocation a row belongs to. They are carried into the
    stock table under their own names, unchanged; they are not ontology concepts.
    """

    totals_fixed_by_design: bool
    note: str = ""
    source_fields: tuple[str, ...] = ()


SAMPLE_DESIGNS: dict[str, SampleDesign] = {
    "resstock": SampleDesign(totals_fixed_by_design=False),
    "comstock": SampleDesign(
        totals_fixed_by_design=True,
        note=(
            "ComStock: NREL's files show floor area set by tract, building type and size, not left to chance. "
            "Resampling models would give ranges for floor area and energy totals that are too wide, often by 2 to 5 "
            "times, so no range is shown for them, nor for counts and shares. Use energy per ft2 by building use for "
            "the sampling range."
        ),
        source_fields=("in.sampling_region_id", "in.comstock_building_type", "in.size_bin_id"),
    ),
}
