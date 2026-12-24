"""Import one state's real ResStock and ComStock tables through the shipped mapping profiles and check the result.

    uv run --extra dev python scripts/check_nrel_profiles.py --data-root /path/to/data --state DC

Run by hand after a change to the profiles, the ontology or the import engine; not part of CI, because it needs
the files that ``python -m microgrid.datasets.oedi`` downloads. Reads only. Exits with 1 if a comparison fails.
"""

from __future__ import annotations

import argparse
import csv
import time
from pathlib import Path

import pandas as pd

from microgrid.datasets.oedi import LOCAL_FOLDER, select
from microgrid.mapping import ImportResult, MappingProfile, import_file
from microgrid.mapping.shipped import load_shipped_profile, shipped_profiles
from microgrid.ontology import Concept, Ontology, load_ontology

# Every published energy value is rounded: to 0.001 million Btu in ResStock and to 0.01 GJ in ComStock. So a total and
# the sum of its n parts may differ by up to (n + 1) half steps in a row with nothing missed or counted twice.
ROUNDING_KWH = {"resstock": 0.29307107, "comstock": 1 / 0.36}
NOT_END_USES = ("total", "net", "purchased", "pv")
# Weighted totals to print. Every energy concept is compared; these are the ones worth reading.
SHOWN = ("electricity.total", "natural_gas.total", ".heating", "all_fuels.total")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-root", type=Path, required=True)
    parser.add_argument("--state", required=True, help="two-letter code")
    args = parser.parse_args(argv)
    ontology = load_ontology()
    ok = [check(name, args.data_root, args.state, ontology) for name in shipped_profiles()]
    print("\nALL CHECKS PASSED" if all(ok) else "\nSOME CHECKS FAILED")
    return 0 if all(ok) else 1


def check(name: str, root: Path, state: str, ontology: Ontology) -> bool:
    profile = load_shipped_profile(name, ontology)
    source = dict(profile.source)
    product = source["product"]
    wanted = select(product, source["release"], source["weather"], state)
    release = root / LOCAL_FOLDER / wanted.layout.folder
    folder = release / wanted.layout.tables[wanted.detail][0] / f"state={wanted.state}"
    paths = [
        p for p in sorted(folder.rglob("*")) if wanted.baseline_pattern.fullmatch(p.relative_to(folder).as_posix())
    ]
    if not paths:
        raise SystemExit(f"no {product} files for {wanted.state} in {folder}")

    print(f"\n===== {name}, {wanted.state} =====")
    start = time.perf_counter()
    results = [import_file(p, profile, ontology) for p in paths]
    seconds = time.perf_counter() - start
    table = pd.concat([r.table for r in results], ignore_index=True)
    linked = [(c, list(fields)) for c in _concepts(ontology) if (fields := getattr(c.links, product))]
    numeric = [(c, f) for c, f in linked if c.key in ("floor_area", "weight") or c.key.startswith("annual_energy.")]
    columns = sorted({f for _, fields in numeric for f in fields})
    raw = pd.concat([pd.read_parquet(p, columns=columns) for p in paths], ignore_index=True)

    rows_in = sum(r.report.rows_in for r in results)
    print(
        f"{rows_in} rows in, {len(table)} rows out, {table['model_id'].nunique()} distinct models, "
        f"{len(paths)} file(s), imported in {seconds:.1f} s"
    )
    return all(
        [
            _verdict("rows in = rows out = rows in the files", rows_in == len(table) == len(raw)),
            _report(results, [c for c, _ in linked]),
            _against_raw(table, raw, numeric),
            _end_uses(table, [c.key for c, _ in linked], ROUNDING_KWH[product]),
            _dictionary(release / "enumeration_dictionary.tsv", profile),
            _shares(table, ontology),
        ]
    )


def _concepts(ontology: Ontology) -> list[Concept]:
    return [*ontology.concepts, *(c for f in ontology.families for c in f.members)]


def _verdict(what: str, good: bool) -> bool:
    print(f"[{'ok' if good else 'FAILED'}] {what}")
    return good


def _report(results: list[ImportResult], linked: list[Concept]) -> bool:
    """The import reports of all files, added up. Only what is not a plain, complete column gets a line."""
    totals: dict[str, dict[str, int]] = {}
    for r in results:
        for c in r.report.concepts:
            t = totals.setdefault(c.concept, dict.fromkeys(("missing", "filled by default", "estimated"), 0))
            t["missing"] += c.missing
            t["filled by default"] += c.filled_by_default
            t["estimated"] += c.estimated
    for concept, counts in totals.items():
        if any(counts.values()):
            print(f"  {concept}: {', '.join(f'{n} {what}' for what, n in counts.items() if n)}")
    for problem in (p for r in results for p in r.report.problems):
        print(f"  {problem.message}")
    unmapped = {f for r in results for f in r.report.unmapped_fields}
    ignored = {f for r in results for f in r.report.ignored_fields}
    never = set.intersection(*({(w, s, repr(v)) for w, s, v in r.report.never_seen} for r in results))
    print(
        f"  {len(totals)} concepts mapped, {len(ignored)} fields ignored, listed settings never seen: {sorted(never)}"
    )
    return all(
        [
            _verdict("every linked concept is mapped", {c.key for c in linked} <= set(totals)),
            _verdict("no unrecognised, mistyped or out-of-range value", not any(r.report.problems for r in results)),
            _verdict("no missing value", not any(t["missing"] for t in totals.values())),
            _verdict("no energy field without a concept", not unmapped),
        ]
    )


def _against_raw(table: pd.DataFrame, raw: pd.DataFrame, numeric: list[tuple[Concept, list[str]]]) -> bool:
    differ = []
    print("  weighted totals, imported and straight from the files:")
    for concept, fields in numeric:
        expected = raw[fields].sum(axis=1, skipna=False)
        if not (table[concept.key] == expected).all():
            differ.append(concept.key)
        if concept.key == "weight":
            print(f"    weight: {table['weight'].sum():,.2f} and {raw['weight'].sum():,.2f} (unweighted sum)")
        elif concept.key == "floor_area" or concept.key.endswith(SHOWN):
            ours, theirs = (
                (x * w).sum() for x, w in ((table[concept.key], table["weight"]), (expected, raw["weight"]))
            )
            print(f"    {concept.key}: {ours:,.2f} and {theirs:,.2f}{'' if ours == theirs else '  DIFFERENT'}")
    what = f"{len(numeric)} number concepts equal their source fields in every row"
    return _verdict(what + (f"; not: {differ}" if differ else ""), not differ)


def _end_uses(table: pd.DataFrame, keys: list[str], step: float) -> bool:
    """Whether the end uses of each fuel add up to its total, and the fuels to the total of all fuels."""
    uses: dict[str, list[str]] = {}
    totals = {}
    for key in keys:
        if key.startswith("annual_energy."):
            _, fuel, use = key.split(".")
            if use == "total":
                totals[fuel] = key
            elif use not in NOT_END_USES:
                uses.setdefault(fuel, []).append(key)
    uses["all_fuels"] = [key for fuel, key in totals.items() if fuel != "all_fuels"]
    good = True
    for fuel, total in totals.items():
        if fuel not in uses:
            print(f"  {fuel}: no end uses published; weighted total {(table[total] * table['weight']).sum():,.0f} kWh")
            continue
        gap = table[total] - table[uses[fuel]].sum(axis=1)
        weighted, whole = ((x * table["weight"]).sum() for x in (gap, table[total]))
        allowed = (len(uses[fuel]) + 1) * step / 2 * 1.001  # the last factor is for ResStock's own conversion to kWh
        what = f"{fuel}: total against {len(uses[fuel])} parts, largest gap in a row {gap.abs().max():.4g} kWh"
        what += f" (rounding allows {allowed:.4g}), weighted {weighted:,.0f} of {whole:,.0f}"
        good &= _verdict(what, bool(gap.abs().max() <= allowed))
    return good


def _dictionary(path: Path, profile: MappingProfile) -> bool:
    """Prints values NREL lists that the profile does not cover, and the reverse. For a person to judge."""
    listed: dict[str, set[str]] = {}
    with path.open(encoding="utf-8", newline="") as text:
        for row in csv.DictReader(text, delimiter="\t"):
            listed.setdefault(row["metadata_column"], set()).add(row["enumeration"])
    for rule in profile.rules:
        if rule.values:
            covered = {source for source, _ in rule.values}
            skipped = {v for skip in dict(rule.args).get("skip", []) for v in skip}
            known = set().union(*(listed.get(f, set()) for f in rule.inputs))
            for what, values in (
                ("in NREL's dictionary, not in the profile", known - covered - skipped),
                ("in the profile, not in NREL's dictionary", covered - known),
            ):
                if values and known:
                    print(f"  {rule.concept}: {what}: {', '.join(map(repr, sorted(values)))}")
    return True


def _shares(table: pd.DataFrame, ontology: Ontology) -> bool:
    print("  weighted share by value:")
    for concept in ontology.concepts:
        if concept.dtype == "category" and concept.key in table:
            share = table.groupby(concept.key, observed=True)["weight"].sum() / table["weight"].sum()
            listing = ", ".join(f"{v} {s:.2%}" for v, s in share.sort_values(ascending=False).items())
            print(f"    {concept.key}: {listing}")
    print("  rows by heating system and heating fuel:")
    cross = pd.crosstab(table["heating_system"], table["heating_fuel"])
    print("\n".join(f"    {line}" for line in cross.to_string().splitlines()))
    return True


if __name__ == "__main__":
    raise SystemExit(main())
