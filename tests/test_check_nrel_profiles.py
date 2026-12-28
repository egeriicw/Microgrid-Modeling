"""scripts/check_nrel_profiles.py on small synthetic tables, in the folders the downloader uses."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

import scripts.check_nrel_profiles as script
from microgrid.datasets.manifest import MANIFEST_NAME, build_manifest, read_manifest, write_manifest
from microgrid.datasets.oedi import DICTIONARY_FILES, LOCAL_FOLDER, StatePlan, _with_plan, select, state_folder
from microgrid.mapping import load_profile, shipped
from tests.mapping.test_shipped_profiles import COMSTOCK, EXPECTED, KWH, PRODUCTS, RESSTOCK, table

TOTALS = {f"out.{fuel}.total{KWH}": 10.0 for fuel in ("electricity", "site_energy")}
HOME = TOTALS | {f"out.electricity.plug_loads{KWH}": 10.0}
SHOP = TOTALS | {f"out.electricity.interior_equipment{KWH}": 10.0}

SHARED, HEAT, COOL = (f"in.hvac_{x}" for x in ("shared_efficiencies", "heating_efficiency", "cooling_efficiency"))
HEAT_2, COOL_2, SHARED_2 = (f"in.hvac_{x}" for x in ("heating_type_and_fuel", "cooling_type", "has_shared_system"))
MF = "in.geometry_building_number_units_mf"
FLAT = {"in.geometry_building_type_recs": "Multi-Family with 5+ Units", MF: "12"}
HOMES = [
    HOME,
    HOME | FLAT | {"bldg_id": 8, "in.tenure": "Not Available", "in.vacancy_status": "Vacant"},
    HOME | FLAT | {SHARED: "Fan Coil Heating and Cooling, Fuel", HEAT: "Shared Heating", COOL: "Shared Cooling"}
    | {HEAT_2: "Natural Gas Shared Heating", SHARED_2: "Heating and Cooling"},
    HOME | {HEAT: "Electric Furnace, 100% AFUE", COOL: "Room AC, EER 8.5"}
    | {HEAT_2: "Electricity Electric Furnace", COOL_2: "Room AC"},
]  # fmt: skip
PTAC = {"in.hvac_system_type": "PTAC with gas boiler", "in.hvac_heat_type": "Boiler "} | {
    "in.hvac_combined_type": "Zone terminal equipment_Boiler _DX"
}


def record(root):
    """Write the manifest anew, as if the files had just been downloaded."""
    write_manifest(build_manifest(root), root / MANIFEST_NAME, root=root)


def write(root, product, release, tables, extra=""):
    """``tables``: path below state=MD -> table. The dictionary lists what the profile covers, and ``extra`` lines."""
    layout = select(product, release, "amy2018", "MD").layout
    folder = root / LOCAL_FOLDER / layout.folder
    for rel, df in tables.items():
        path = folder / layout.tables["full"][0] / "state=MD" / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(path)
    name = f"{product}_{release}"
    lines = ["metadata_column\tenumeration\tenumeration_description"]
    for rule in shipped.load_shipped_profile(name).rules:
        for values in EXPECTED.get((name, rule.concept), {}).values():
            lines += [f"{rule.inputs[-1]}\t{v}\tx" for v in values.split("|")]
    for other in DICTIONARY_FILES:
        (folder / other).write_text("x")
    (folder / "enumeration_dictionary.tsv").write_text("\n".join(lines) + extra)
    record(root)


def write_homes(root, *rows, extra=""):
    write(root, "resstock", "2025_release_1", {"MD_upgrade0.parquet": table(RESSTOCK, *rows)}, extra)


def write_shops(root, *rows):
    """One county file per row."""
    files = {}
    for i, row in enumerate(rows):
        county = f"G24003{i + 1}0"
        place = {"in.nhgis_county_gisjoin": county, "in.nhgis_tract_gisjoin": f"{county}700101"}
        files[f"county={county}/MD_{county}_upgrade0.parquet"] = table(COMSTOCK, SHOP | place | row)
    write(root, "comstock", "2025_release_3", files)


@pytest.fixture
def root(tmp_path):
    folder = tmp_path / "root"
    folder.mkdir()
    write_homes(folder, *HOMES)
    write_shops(folder, {}, PTAC, {"in.number_stories": "over_25"})
    return folder


@pytest.fixture
def run(root, capsys):
    def go(state="MD"):
        code = script.main(["--data-root", str(root), "--state", state])
        out = capsys.readouterr().out
        assert ("SOME CHECKS FAILED" in out) == bool(code)
        return code, [line for line in out.splitlines() if line.startswith("[FAILED]")], out

    return go


def failures(run):
    code, failed, _ = run()
    assert code == 1
    return "\n".join(failed)


@pytest.fixture
def edit(tmp_path, monkeypatch):
    """Let the script load a copy of one shipped profile with some text replaced."""

    def go(name, *changes):
        text = (Path(shipped.__file__).with_name("profiles") / f"{name}.yaml").read_text()
        for old, new in changes:
            assert text.count(old) >= 1, old
            text = text.replace(old, new)
        path = tmp_path / "edited.yaml"
        path.write_text(text)
        monkeypatch.setattr(
            script,
            "load_shipped_profile",
            lambda n, o=None: load_profile(path, o) if n == name else shipped.load_shipped_profile(n, o),
        )

    return go


def test_a_clean_state_passes(run):
    code, failed, out = run()
    assert (code, failed) == (0, [])
    assert "4 rows in, 4 rows out, 2 distinct models, 1 file(s)" in out
    assert "3 rows in, 3 rows out, 1 distinct models, 3 file(s)" in out
    assert "stories: 1 estimated" in out  # only the last county has a band


def test_no_files_is_an_error(run):
    with pytest.raises(SystemExit, match="VA.*; run the download first"):
        run("VA")


def test_the_data_root_can_come_from_the_environment(root, monkeypatch, capsys):
    monkeypatch.setenv("MICROGRID_DATA_DIR", str(root))
    assert script.main(["--state", "MD"]) == 0
    monkeypatch.setenv("MICROGRID_DATA_DIR", str(root / "elsewhere"))
    assert script.main(["--state", "MD", "--data-root", str(root)]) == 0  # the option goes before the variable


def test_without_a_data_root_the_error_names_both_ways_to_give_it(monkeypatch, capsys):
    monkeypatch.delenv("MICROGRID_DATA_DIR", raising=False)
    with pytest.raises(SystemExit) as stop:
        script.main(["--state", "MD"])
    assert stop.value.code == 2
    err = capsys.readouterr().err
    assert "--data-root" in err and "MICROGRID_DATA_DIR" in err


# --- the files are what was downloaded ------------------------------------------------------------------------------------


def edited_table(root, change):
    path = next(root.rglob("MD_upgrade0.parquet"))
    change(pd.read_parquet(path)).to_parquet(path)


def plan_shops(root, *, complete=True, more=()):
    sel = select("comstock", "2025_release_3", "amy2018", "MD")
    manifest = read_manifest(root / MANIFEST_NAME)
    files = (*(f for f in manifest.files if f.startswith(state_folder(sel))), *more)
    write_manifest(_with_plan(manifest, sel, StatePlan(files, complete)), root / MANIFEST_NAME, root=root)


def test_weights_that_were_changed_are_a_failure(root, run):
    """Nothing in the table itself shows it: every weight times 1.3 is a sound table."""
    edited_table(root, lambda df: df.assign(weight=df["weight"] * 1.3))
    failed = failures(run)
    assert "resstock" in failed and "changed since download: oedi/" in failed and "download again" in failed
    record(root)  # with a manifest that knows only the changed table, nothing can tell
    assert run()[0] == 0


def test_a_few_bytes_overwritten_are_a_failure(root, run):
    path = next(root.rglob("MD_upgrade0.parquet"))
    data = bytearray(path.read_bytes())
    data[200:208] = b"\0" * 8
    path.write_bytes(data)
    assert "changed since download" in failures(run)


def test_a_missing_county_file_is_a_failure(root, run):
    next(root.rglob("*G2400320_upgrade0.parquet")).unlink()
    assert "missing: oedi/" in failures(run)


def test_a_county_file_that_never_arrived_is_a_failure(root, run):
    plan_shops(root, complete=False, more=("oedi/2025/x/county=G2400990/MD_G2400990_upgrade0.parquet",))
    failed = failures(run)
    assert "missing: oedi/2025/x" in failed and "not complete" in failed


def test_a_download_under_way_or_cut_off_is_a_failure(root, run):
    table = next(root.rglob("*G2400320_upgrade0.parquet"))
    table.with_name(f".{table.name}.{'0' * 32}.part").write_bytes(b"half")
    assert "under way or cut off" in failures(run)


def test_a_table_that_is_not_part_of_the_download_is_a_failure(root, run):
    plan_shops(root)
    assert run()[0] == 0
    table = next(root.rglob("*G2400320_upgrade0.parquet"))
    other = table.parents[1] / "county=G2400990" / "MD_G2400990_upgrade0.parquet"
    other.parent.mkdir()
    other.write_bytes(table.read_bytes())
    assert "not in the manifest: oedi/" in failures(run)


def test_a_table_of_an_older_download_is_a_failure(root, run):
    plan_shops(root)
    sel = select("comstock", "2025_release_3", "amy2018", "MD")
    manifest = read_manifest(root / MANIFEST_NAME)
    files = [f for f in manifest.files if f.startswith(state_folder(sel))]
    changed = _with_plan(manifest, sel, StatePlan(tuple(files[1:]), True))
    write_manifest(changed, root / MANIFEST_NAME, root=root)
    assert f"not part of the recorded download: {files[0]}" in failures(run)


@pytest.mark.parametrize(("place", "what"), [("elsewhere", "links"), ("../elsewhere", "outside the data root")])
def test_a_folder_that_is_a_link_is_a_failure(root, run, place, what):
    folder = next(root.rglob("county=G2400320"))
    away = root / place
    folder.rename(away)
    folder.symlink_to(away)
    assert what in failures(run)


@pytest.mark.parametrize("damage", [lambda p: p.unlink(), lambda p: p.write_text("{")])
def test_without_a_usable_manifest_nothing_is_accepted(root, run, damage):
    damage(root / MANIFEST_NAME)
    failed = failures(run)
    assert "manifest" in failed and "download" in failed


def test_a_table_that_cannot_be_read_gives_one_line_per_product(root, run):
    next(root.rglob("MD_upgrade0.parquet")).write_bytes(b"cut off")
    record(root)
    code, failed, out = run()
    assert (code, len(failed)) == (1, 1) and "resstock" in failed[0]
    assert "3 rows in, 3 rows out" in out  # the other product is still checked


def test_a_value_the_profile_does_not_know_gives_a_line(root, run):
    write_homes(root, HOME | {"in.tenure": "Squatter"})
    code, failed, out = run()
    assert (code, len(failed)) == (1, 1) and "Squatter" in out


@pytest.mark.parametrize("state", ["Maryland", "M1"])
def test_a_wrong_state_code_is_a_usage_error(root, state, capsys):
    with pytest.raises(SystemExit) as stop:
        script.main(["--data-root", str(root), "--state", state])
    assert stop.value.code == 2 and "two-letter" in capsys.readouterr().err


def test_the_output_says_what_is_not_checked(root, run):
    out = run()[2]
    assert "Not checked:" in out and "NREL has changed" in out
    assert "does not say which files the state consists of" in out  # no record of the download in this manifest
    sel = select("resstock", "2025_release_1", "amy2018", "MD")
    manifest = read_manifest(root / MANIFEST_NAME)
    files = tuple(f for f in manifest.files if f.startswith(state_folder(sel)))
    write_manifest(_with_plan(manifest, sel, StatePlan(files, True)), root / MANIFEST_NAME, root=root)
    plan_shops(root)
    assert "does not say which files" not in run()[2]


# --- energy -------------------------------------------------------------------------------------------------------------


def test_energy_missing_from_the_end_uses_is_a_failure(root, run):
    write_homes(root, HOME, HOME | {f"out.electricity.plug_loads{KWH}": 5.0})
    assert "largest gap in a row 5 kWh" in failures(run)


def test_a_small_gap_in_every_row_is_a_failure(root, run):
    """2 kWh in a row is within the rounding of 26 end uses, but rounding does not go the same way in every row."""
    write_homes(root, *[HOME | {f"out.electricity.plug_loads{KWH}": 8.0}] * 300)
    failed = failures(run)
    assert "electricity: weighted gap" in failed and "largest gap" not in failed


# --- location -----------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("change", "what"),
    [
        ({"in.state": "OH"}, "location_state"),
        ({"in.nhgis_county_gisjoin": "G3900010"}, "location_county"),
        ({"in.nhgis_county_gisjoin": "G2405100"}, "location_county"),  # right state, but not the file's county
        ({"in.nhgis_puma_gisjoin": "G39001004"}, "location_puma"),
        ({"in.nhgis_tract_gisjoin": "G3900010700101"}, "location_tract"),
        ({"in.nhgis_tract_gisjoin": "G2405100700101"}, "location_tract"),
    ],
)
def test_a_shop_in_the_wrong_place_is_a_failure(root, run, change, what):
    write_shops(root, {}, change)
    assert what in failures(run)


@pytest.mark.parametrize(
    ("place", "what"), [("G3900010, G24001004", "location_county"), ("G2400310, G39001004", "location_puma")]
)
def test_a_home_in_the_wrong_place_is_a_failure(root, run, place, what):
    write_homes(root, HOME, HOME | {"in.county_and_puma": place})
    assert what in failures(run)


def test_a_place_in_another_state_is_a_failure(root, run):
    write_homes(root, HOME, HOME | {"in.city": "OH, Cleveland"})
    assert "location_place is in MD: wrong in 1 rows" in failures(run)


def test_homes_without_a_named_place_pass_and_places_are_listed(root, run):
    nowhere = [HOME | {"in.city": c, "weight": 100.0} for c in ("In another census Place", "Not in a census Place")]
    write_homes(root, HOME, HOME, *nowhere)
    code, _, out = run()
    assert code == 0
    assert "Bethesda, MD: 2 rows, 505 units (71.63%)" in out
    assert "no named place: 2 rows, 200 units (28.37%)" in out


def test_a_state_where_no_home_has_a_named_place_passes(root, run):
    write_homes(root, HOME | {"in.city": "Not in a census Place"})
    assert run()[0] == 0


def test_a_real_place_or_an_empty_field_read_as_no_place_is_a_failure(root, run, edit):
    write_homes(root, HOME, HOME | {"in.city": None})
    assert "location_place is missing exactly where" in failures(run)
    write_homes(root, HOME, HOME | {"in.city": "MD, Rockville"})
    edit(
        RESSTOCK,
        ("missing_tokens: [In another census Place,", 'missing_tokens: ["MD, Rockville", In another census Place,'),
    )
    assert "location_place is missing exactly where" in failures(run)


# --- categories ---------------------------------------------------------------------------------------------------------


def test_a_dictionary_value_the_profile_does_not_cover_is_a_failure(root, run):
    write_homes(root, HOME, extra="\nin.vintage\t1890s\tx")
    failed = failures(run)
    assert "'1890s'" in failed and "vintage" in failed


def test_shared_systems_are_known_to_be_left_out(root, run):
    write_homes(root, HOME, extra=f"\n{HEAT}\tShared Heating\tx\n{COOL}\tShared Cooling\tx")
    assert run()[0] == 0


def test_a_category_field_the_dictionary_does_not_have_is_a_failure(root, run):
    path = next(root.rglob("resstock*/enumeration_dictionary.tsv"))
    path.write_text("\n".join(line for line in path.read_text().splitlines() if "in.tenure" not in line))
    record(root)
    assert "tenure" in failures(run)


SWAPS = {
    "ComStock furnace and boiler": (
        COMSTOCK,
        [("Furnace: furnace", "Furnace: boiler"), ('"Boiler ": boiler', '"Boiler ": furnace')],
        "heating_system",
    ),
    "ComStock room and central": (COMSTOCK, [("PTAC with gas boiler: room_ac", "PTAC with gas boiler: central_ac")], "cooling_system"),
    "ResStock furnace": (RESSTOCK, [('80% AFUE": furnace', '80% AFUE": boiler')], "heating_system"),
    "ResStock electric furnace": (RESSTOCK, [('Furnace, 100% AFUE": electric_resistance', 'Furnace, 100% AFUE": furnace')], "heating_system"),
    "ResStock shared boiler": (RESSTOCK, [('Cooling, Fuel": boiler', 'Cooling, Fuel": furnace')], "heating_system"),
    "ResStock shared chiller": (RESSTOCK, [('Cooling, Fuel": chiller', 'Cooling, Fuel": central_ac')], "cooling_system"),
    "ResStock room": (RESSTOCK, [('8.5": room_ac', '8.5": central_ac')], "cooling_system"),
    "vacant": (RESSTOCK, [("Not Available: vacant", "Not Available: unknown")], "tenure"),
    "owner": (RESSTOCK, [("Owner: owner", "Owner: vacant")], "tenure"),
}  # fmt: skip


@pytest.mark.parametrize("case", SWAPS)
def test_a_wrong_target_is_a_failure(run, edit, case):
    name, changes, what = SWAPS[case]
    edit(name, *changes)
    assert what in failures(run)


def test_a_value_the_second_field_has_and_the_script_does_not_know_is_a_failure(root, run):
    write_homes(root, HOME | {HEAT_2: "Void"})
    assert "heating_system" in failures(run)


# --- estimates and defaults ---------------------------------------------------------------------------------------------


def test_story_bands_without_the_estimate_flag_are_a_failure(run, edit):
    edit(COMSTOCK, ('    estimate_when: ["15_25", over_25]\n', ""))
    assert "stories" in failures(run)


def test_one_band_without_the_flag_is_a_failure(root, run, edit):
    write_shops(root, {"in.number_stories": "15_25"}, {"in.number_stories": "over_25"})
    edit(COMSTOCK, ('estimate_when: ["15_25", over_25]', "estimate_when: [over_25]"))
    assert "stories" in failures(run)


def test_an_apartment_that_gets_the_one_unit_default_is_a_failure(root, run):
    write_homes(root, HOME, HOME | FLAT | {MF: "None"})
    assert "dwelling_units" in failures(run)


# --- no crash after a failure -------------------------------------------------------------------------------------------


def test_an_energy_field_that_is_only_reported_as_unmapped(run, edit):
    edit(RESSTOCK, ("unmapped_fields: fail", "unmapped_fields: report"), ("      plug_loads: plug_loads\n", ""))
    failed = failures(run)
    assert "every linked concept is mapped" in failed and "no energy field without a concept" in failed


def test_a_missing_total_or_plain_concept(run, edit):
    edit(RESSTOCK, ("unmapped_fields: fail", "unmapped_fields: report"), ("      total: total\n", ""))
    assert "every linked concept is mapped" in failures(run)
    edit(RESSTOCK, ("  weight: {from: weight}\n", ""))
    assert "every linked concept is mapped" in failures(run)


def test_an_unrecognised_value_that_is_only_reported(root, run, edit):
    edit(RESSTOCK, ("unmapped_values: fail", "unmapped_values: report"))
    write_homes(root, HOME | {"in.county_and_puma": "x", HEAT: "Stove", "in.tenure": "x"})
    failed = failures(run)
    assert "no unrecognised" in failed and "location_county" in failed and "heating_system" in failed


def test_every_state_has_a_code():
    assert len(script.STATE_CODES) == len(set(script.STATE_CODES.values())) == 51
    assert (script.STATE_CODES["MD"], script.STATE_CODES["DC"], script.STATE_CODES["WY"]) == ("24", "11", "56")
    assert set(PRODUCTS.values()) == set(script.ROUNDING_KWH)
