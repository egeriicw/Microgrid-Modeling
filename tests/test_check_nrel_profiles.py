"""scripts/check_nrel_profiles.py on small synthetic tables, in the folders the downloader uses."""

from __future__ import annotations

import pytest

from microgrid.datasets.oedi import LOCAL_FOLDER, select
from scripts.check_nrel_profiles import main
from tests.mapping.test_shipped_profiles import COMSTOCK, KWH, RESSTOCK, table

TOTALS = {f"out.{fuel}.total{KWH}": 10.0 for fuel in ("electricity", "site_energy")}
HOME = TOTALS | {f"out.electricity.plug_loads{KWH}": 10.0}
SHOP = TOTALS | {f"out.electricity.interior_equipment{KWH}": 10.0}


def write(root, product, release, tables):
    """``tables``: path below state=XX -> table."""
    layout = select(product, release, "amy2018", "XX").layout
    folder = root / LOCAL_FOLDER / layout.folder
    for rel, df in tables.items():
        path = folder / layout.tables["full"][0] / "state=XX" / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(path)
    lines = ["metadata_column\tenumeration\tenumeration_description", "in.vintage\t1890s\tx", "in.tenure\tOwner\tx"]
    (folder / "enumeration_dictionary.tsv").write_text("\n".join(lines))


@pytest.fixture
def root(tmp_path):
    homes = table(RESSTOCK, HOME, HOME | {"bldg_id": 8})
    write(tmp_path, "resstock", "2025_release_1", {"XX_upgrade0.parquet": homes})
    counties = {
        "G2400310": table(COMSTOCK, SHOP, SHOP),
        "G2400330": table(COMSTOCK, SHOP | {"in.number_stories": "over_25"}),
    }
    files = {f"county={c}/XX_{c}_upgrade0.parquet": df for c, df in counties.items()}
    write(tmp_path, "comstock", "2025_release_3", files)
    return tmp_path


def test_a_clean_state_passes(root, capsys):
    assert main(["--data-root", str(root), "--state", "XX"]) == 0
    out = capsys.readouterr().out
    assert "2 rows in, 2 rows out, 2 distinct models, 1 file(s)" in out
    assert "3 rows in, 3 rows out, 1 distinct models, 2 file(s)" in out
    assert "stories: 1 estimated" in out  # only the second county has a band
    assert "'1890s'" in out  # a value the dictionary lists and the profile does not cover


def test_energy_missing_from_the_end_uses_is_a_failure(root, capsys):
    path = next(root.glob("**/XX_upgrade0.parquet"))
    short = HOME | {f"out.electricity.plug_loads{KWH}": 5.0}
    table(RESSTOCK, HOME, short).to_parquet(path)
    assert main(["--data-root", str(root), "--state", "XX"]) == 1
    assert "largest gap in a row 5 kWh" in capsys.readouterr().out


def test_no_files_is_an_error(root):
    with pytest.raises(SystemExit, match="YY"):
        main(["--data-root", str(root), "--state", "YY"])
