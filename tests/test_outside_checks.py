"""scripts/outside_checks.py: the calculations and readers, on made-up numbers only."""

from __future__ import annotations

import math
import zipfile

import openpyxl
import pandas as pd
import pytest

import scripts.outside_checks as oc


def test_ratio_and_refusal():
    assert oc.ratio(3, 4) == 0.75
    for bad in (0, -1, math.nan):
        with pytest.raises(oc.OutsideCheckError):
            oc.ratio(1, bad)


def test_unit_conversions():
    assert oc.kwh_to_tbtu(1e9) == pytest.approx(3.41214)  # 1 TWh
    assert oc.mmcf_to_tbtu(1000, 1.036) == pytest.approx(1.036)  # a billion cubic feet


def test_weighted_total_refuses_missing_values():
    df = pd.DataFrame({"weight": [2.0, 3.0], "kwh": [10.0, 1.0]})
    assert oc.weighted_total(df, "kwh") == 23
    df.loc[0, "kwh"] = None
    with pytest.raises(oc.OutsideCheckError, match="missing"):
        oc.weighted_total(df, "kwh")


def test_ranges():
    df = pd.DataFrame({"weight": [2.0] * 4, "kwh": [1.0, 3.0, 1.0, 3.0]})
    assert oc.total_half_width(df, "kwh") == pytest.approx(1.645 * 2 * 2 * math.sqrt(4 / 3))
    assert oc.count_half_width(25, 100, 10) == pytest.approx(1.645 * 10 * math.sqrt(100 * 0.25 * 0.75))
    assert oc.count_half_width(100, 100, 10) == 0
    with pytest.raises(oc.OutsideCheckError, match="equal weights"):
        oc.total_half_width(df.assign(weight=[1.0, 2.0, 1.0, 1.0]), "kwh")


def test_tract_codes_round_trip():
    assert oc.gisjoin_tract_to_geoid("G3900350107701") == "39035107701"
    assert oc.geoid_to_gisjoin_tract("39035107701") == "G3900350107701"
    for bad in ("3900350107701", "G390035010770", "G3910350107701"):
        with pytest.raises(oc.OutsideCheckError):
            oc.gisjoin_tract_to_geoid(bad)
    with pytest.raises(oc.OutsideCheckError):
        oc.geoid_to_gisjoin_tract("39035")


def test_classify_codes():
    got = oc.classify_codes(["a", "b", "c", "d"], {"a", "b"}, {"a", "c"})
    assert got == {"both": {"a"}, "2010 only": {"b"}, "2020 only": {"c"}, "neither": {"d"}}


def test_land_share_in_place():
    blocks = pd.DataFrame(
        {
            "block": ["39035000100" + "1000", "39035000100" + "1001", "39035000200" + "1000", "39035990000" + "0001"],
            "place": ["16000", None, "61000", "16000"],
            "land": [30, 10, 5, 0],
        }
    )
    got = oc.land_share_in_place(blocks, "16000")
    assert got.to_dict() == {"39035000100": 0.75, "39035000200": 0.0}  # the all-water tract is left out
    with pytest.raises(oc.OutsideCheckError, match="twice"):
        oc.land_share_in_place(pd.concat([blocks, blocks]), "16000")


GROUPS = {"Gas": (["Natural Gas"], [2]), "Rest": (["Wood", "None"], [3, 4])}


def test_shares_model_and_census():
    df = pd.DataFrame({"weight": [1.0, 1.0, 2.0], "fuel": ["Natural Gas", "Wood", "None"]})
    assert oc.shares(df, "fuel", GROUPS) == {"Gas": 0.25, "Rest": 0.75}
    with pytest.raises(oc.OutsideCheckError, match="Coal"):
        oc.shares(df.replace("Wood", "Coal"), "fuel", GROUPS)
    assert oc.acs_shares([10, 4, 5, 1], GROUPS) == {"Gas": 0.4, "Rest": 0.6}
    with pytest.raises(oc.OutsideCheckError):
        oc.acs_shares([10, 4, 5, 2], GROUPS)  # lines do not add up
    with pytest.raises(oc.OutsideCheckError):
        oc.acs_shares([10, 4, 5, 1, 0], GROUPS)  # a line in no group


@pytest.mark.parametrize(("groups", "lines"), [(oc.FUEL_GROUPS, 10), (oc.TYPE_GROUPS, 11), (oc.AGE_GROUPS, 11)])
def test_shipped_groups_use_every_census_line_once(groups, lines):
    assert sorted(n for _, ns in groups.values() for n in ns) == list(range(2, lines + 1))


def test_read_seds(tmp_path):
    path = tmp_path / "seds.csv"
    path.write_text(
        '"Data_Status","MSN","StateCode","Year","Data"\n'
        '"x","NGRCP","DC","2018",7\n"x","NGRCP","DC","2019",8\n"x","OTHER","DC","2018",9\n'
    )
    assert oc.read_seds(path, ["NGRCP"], 2018) == {("NGRCP", "DC"): 7.0}
    with pytest.raises(oc.OutsideCheckError, match="missing file"):
        oc.read_seds(tmp_path / "no.csv", ["NGRCP"], 2018)


def test_read_acs_table_file(tmp_path):
    path = tmp_path / "t.dat"
    path.write_text("GEO_ID|B1_E001|B1_M001|B1_E002|B1_M002\n0400000US11|10|1|4|2\n0400000US24|20|1|5|2\n")
    assert oc.read_acs(path, ["0400000US11"]) == {"0400000US11": [10.0, 4.0]}
    path.write_text("<html>Request Rejected</html>\n")
    with pytest.raises(oc.OutsideCheckError, match="not an ACS"):
        oc.read_acs(path, ["0400000US11"])


def test_read_acs_sequence(tmp_path):
    lookup = tmp_path / "lookup.txt"
    lookup.write_text("File ID,Table ID,Seq,Line,Start,Cells,x,Title\nACSSF,B9,0007,,8,2 CELLS,,THING\n")
    geo = [""] * 49
    geo[4], geo[48] = "0000001", "04000US11"
    (tmp_path / "g20165dc.csv").write_text(",".join(geo) + "\n")
    with zipfile.ZipFile(tmp_path / "20165dc0007000.zip", "w") as archive:
        archive.writestr("e20165dc0007000.txt", "ACSSF,2016e5,dc,000,0007,0000001,99,12,34,56\n")
    assert oc.read_acs_sequence(tmp_path, lookup, 2016, "dc", "B9") == {"04000US11": [12.0, 34.0]}


def test_read_cbecs_withheld_cells_and_first_label_wins(tmp_path):
    book = openpyxl.Workbook()
    sheet = book.active
    sheet.title = "data"
    for row in (["Title", None, None], ["Office ", 5, "Q"], ["Office", 9, 9], ["Heading", None, None]):
        sheet.append(row)
    book.save(tmp_path / "c.xlsx")
    got = oc.read_cbecs(tmp_path / "c.xlsx", {"n": 1, "area": 2})
    assert list(got) == ["Office"] and got["Office"]["n"] == 5 and math.isnan(got["Office"]["area"])


def test_read_gas_page(tmp_path):
    path = tmp_path / "g.htm"
    cells = "".join(f"<td>{1000 + n:,}</td>" for n in range(10))
    path.write_text(f"<tr><td>2010's</td>{cells}</tr>")
    assert oc.read_gas_page(path) == 1008
    path.write_text("<tr><td>2010's</td><td>1</td></tr>")
    with pytest.raises(oc.OutsideCheckError):
        oc.read_gas_page(path)


def test_replaced_and_present(tmp_path):
    path = tmp_path / "rel.txt"
    path.write_text("GEOID_TRACT_20|GEOID_TRACT_10|AREALAND_PART\nn1|o1|5\nn2|o2|0\nn3|o3|5\n", encoding="utf-8-sig")
    assert oc.replaced_and_present(path, {"o1", "o2", "o3"}, {"n1", "n2"}) == {"o1"}


def test_missing_data_is_reported_not_traced(tmp_path, capsys):
    assert oc.main(["--data-root", str(tmp_path)]) == 2
    assert "missing file" in capsys.readouterr().err


def test_markdown():
    assert oc.markdown(["a", "b"], [[1, "x"]]) == "| a | b |\n|---|---|\n| 1 | x |"


def _census(folder, state="24_MD"):
    """Block files of a made-up state: tract 000100 in the city, 000200 half, 000300 a quarter; 24003 is elsewhere."""
    fips, _ = state.split("_")
    rows = [("001", "000100", "1000", 10), ("001", "000200", "1000", 5), ("001", "000200", "1001", 5)]
    rows += [("005", "000300", "1000", 5), ("005", "000300", "1001", 15), ("003", "000400", "1000", 7)]
    places = ["07125", "07125", "", "07125", "", "99999"]
    head = [f"{c}_{y}" for y in (2010, 2020) for c in ("STATE", "COUNTY", "TRACT", "BLK", "AREALAND")]
    lines = ["|".join(head)] + ["|".join([fips, *map(str, r)] * 2) for r in rows]
    folder.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(folder / f"TAB2010_TAB2020_ST{fips}.zip", "w") as archive:
        archive.writestr("tab.txt", "\n".join(lines), zipfile.ZIP_DEFLATED)
    for year, sep in ((2010, ","), (2020, "|")):
        text = [sep.join(("BLOCKID", "PLACEFP"))]
        text += [sep.join((fips + c + t + b, p)) for (c, t, b, _), p in zip(rows, places, strict=True)]
        with zipfile.ZipFile(folder / f"baf{year}_BlockAssign_ST{state}.zip", "w") as archive:
            archive.writestr(f"BlockAssign_ST{state}_INCPLACE_CDP.txt", "\n".join(text))


def _write(root, *more):
    return oc.main(["--data-root", str(root), "--write-tracts", str(root / "t.csv"), *more])


def test_the_tract_list_of_any_city_is_written_and_can_be_used(tmp_path, capsys):
    from microgrid.reference import Place, tracts_for

    _census(tmp_path / "outside/census")
    assert _write(tmp_path, "--census-place", "2407125") == 0
    assert "3 tract codes touch place 2407125, 2 are mostly inside" in capsys.readouterr().out
    got = pd.read_csv(tmp_path / "t.csv", dtype={"tract_geoid": str})
    assert list(got["tract_geoid"]) == ["24001000100", "24001000200", "24005000300"]  # in two counties
    assert list(got["land_share_2010"]) == list(got["land_share_2020"]) == [1, 0.5, 0.25]
    assert list(got["in_place"]) == [True, True, False]
    city = Place("city", "City, MD", census_place="2407125", tract_file="t.csv")
    assert tracts_for(city, tmp_path).either == {"24001000100", "24001000200"}


def test_a_tract_list_that_exists_is_replaced_only_with_force(tmp_path, capsys):
    _census(tmp_path / "outside/census")
    (tmp_path / "t.csv").write_text("mine")
    assert _write(tmp_path, "--census-place", "2407125") == 2
    assert "--force" in capsys.readouterr().err and (tmp_path / "t.csv").read_text() == "mine"
    assert _write(tmp_path, "--census-place", "2407125", "--force") == 0
    assert (tmp_path / "t.csv").read_text().startswith("tract_geoid")
    with pytest.raises(SystemExit):
        oc.main(["--data-root", str(tmp_path), "--force"])


@pytest.mark.parametrize(
    ("name", "url"),
    [
        ("TAB2010_TAB2020_ST24.zip", "rel2020/t10t20/TAB2010_TAB2020_ST24.zip"),
        ("baf2010_BlockAssign_ST24_MD.zip", "data/baf/BlockAssign_ST24_MD.zip"),
        ("baf2020_BlockAssign_ST24_MD.zip", "data/baf2020/BlockAssign_ST24_MD.zip"),
    ],
)
def test_a_missing_census_file_is_named_with_its_address(tmp_path, capsys, name, url):
    _census(tmp_path / "outside/census")
    (tmp_path / "outside/census" / name).unlink()
    assert _write(tmp_path, "--census-place", "2407125") == 2
    err = capsys.readouterr().err
    assert name in err and url in err and not (tmp_path / "t.csv").exists()


@pytest.mark.parametrize(
    ("code", "match"), [("07125", "seven digits"), ("2412345", "check the code"), ("9907125", "no state")]
)
def test_a_wrong_place_code_is_refused(tmp_path, capsys, code, match):
    _census(tmp_path / "outside/census")
    assert _write(tmp_path, "--census-place", code) == 2
    assert match in capsys.readouterr().err and not (tmp_path / "t.csv").exists()


def test_a_tract_list_needs_a_place(tmp_path, capsys):
    with pytest.raises(SystemExit):
        _write(tmp_path)
    assert "--census-place" in capsys.readouterr().err
