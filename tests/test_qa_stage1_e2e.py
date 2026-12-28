"""Stage 1 end-to-end QC: tests for faults no earlier test caught, and for defects a first use of Delaware showed.

Place in ``tests/``. Tests named ``test_defect_...`` fail until the defect they describe is mended.
"""

from __future__ import annotations

import os
import subprocess
import sys

import numpy as np
import pytest

import scripts.check_nrel_profiles as check_script
from microgrid.datasets import oedi, timeseries
from microgrid.datasets.oedi import OediError
from microgrid.profiles import ProfileError
from microgrid.profiles.clock import STATES
from microgrid.stock import table as stock_table
from microgrid.stock.summary import _average
from tests.profiles import helpers as h
from tests.profiles.test_reduce import run as reduce_file
from tests.test_check_nrel_profiles import HOMES, write_homes, write_shops
from tests.test_datasets_oedi import COUNTIES, FakeStore, com_key
from tests.test_datasets_oedi import fetch as fetch_annual
from tests.test_datasets_oedi import sel as annual
from tests.test_datasets_oedi import store as annual_store  # noqa: F401
from tests.test_datasets_timeseries import IDS, Flaky, fetch, key, sel, store  # noqa: F401

# --- faults that no test caught ---


def test_a_model_replaced_by_one_of_the_same_size_stops_the_run(sel, store, tmp_path) -> None:  # noqa: F811
    fetch(sel, tmp_path, store)
    store.objects[key("7")] = b"RAW-7" * 10  # as long as before
    with pytest.raises(OediError, match="replaced"):
        fetch(sel, tmp_path, store)


def test_too_many_requests_is_tried_again(sel, store, tmp_path) -> None:  # noqa: F811
    flaky = Flaky({key("7"): store.objects[key("7")]}, times=2, code=429)
    assert fetch(sel, tmp_path, flaky).complete


def test_disk_space_counts_the_raw_files_under_way(sel, store, tmp_path, monkeypatch) -> None:  # noqa: F811
    largest = max(len(store.objects[key(m)]) for m in IDS)
    monkeypatch.setattr(timeseries, "_free_bytes", lambda root: 8 * largest - 1)
    with pytest.raises(OediError, match="disk space"):
        fetch(sel, tmp_path, store, workers=8)


def test_end_uses_a_hundredth_of_a_kwh_short_in_an_hour_are_refused(tmp_path) -> None:
    df = h.frame("resstock")
    c = h.column("resstock", "natural_gas", "heating")
    df.loc[1000, c] = np.float32(df.loc[1000, c] + 0.01)
    with pytest.raises(ProfileError, match="do not add up"):
        reduce_file(tmp_path, df)


def test_the_average_of_a_figure_with_negative_parts_uses_their_size() -> None:
    assert _average(np.array([1.0, 0.0]), np.array([-1.0, 3.0])) == 0.25


def test_the_stock_table_names_the_version_of_the_profile_it_used(tmp_path, monkeypatch) -> None:
    from dataclasses import replace

    from tests.stock.helpers import write_shops as write_stock

    write_stock(tmp_path)
    load = stock_table.load_shipped_profile
    monkeypatch.setattr(stock_table, "load_shipped_profile", lambda n, o: replace(load(n, o), version=7))
    built = stock_table.build_stock_table("comstock", "2025_release_3", "amy2018", "MD", tmp_path)
    assert built.provenance.profile_version == 7


# West and east ends of the states' land, in degrees, from general knowledge, to the nearest half degree outwards.
EXTENT = {
    "DE": (-76.0, -75.0), "DC": (-77.5, -76.5), "MD": (-79.5, -75.0), "PA": (-81.0, -74.5), "VA": (-84.0, -75.0),
    "OH": (-85.0, -80.5), "NJ": (-76.0, -73.5), "NY": (-80.0, -71.5), "WV": (-83.0, -77.5), "NC": (-84.5, -75.0),
    "IL": (-92.0, -87.0), "IN": (-88.5, -84.5), "TX": (-107.0, -93.5), "CA": (-124.5, -114.0), "WA": (-125.0, -116.5),
}  # fmt: skip
WHOLLY_EASTERN = "CT DE DC GA ME MD MA NH NJ NY NC OH PA RI SC VT VA WV".split()


@pytest.mark.parametrize("state", EXTENT)
def test_the_middle_of_a_state_is_inside_it(state) -> None:
    west, east = EXTENT[state]
    assert west < STATES[state].longitude < east


def test_which_states_are_wholly_on_eastern_time() -> None:
    assert sorted(s for s, v in STATES.items() if v.eastern) == sorted(WHOLLY_EASTERN)


# --- defects ---


def test_defect_a_killed_download_that_is_run_again_can_be_used(annual_store: FakeStore, tmp_path) -> None:  # noqa: F811
    """The runbook says to run the command again. It ends with "done" and --verify says OK, but the summary, the report
    and the hourly check refuse the state for an hour because of the killed run's hidden file."""
    fetch_annual(tmp_path, annual_store)
    table = oedi.local_path(tmp_path, next(o for o in oedi.plan(annual(), opener=annual_store) if COUNTIES[0] in o.key))
    (table.parent / f".{table.name}.{'0' * 32}.part").write_bytes(b"half")  # left by a run killed a moment ago
    fetch_annual(tmp_path, annual_store)
    assert com_key(COUNTIES[0]) in annual_store.objects
    assert oedi.partial_files(annual(), tmp_path) == []


def _check(root) -> subprocess.CompletedProcess[str]:
    command = [sys.executable, check_script.__file__, "--data-root", str(root), "--state", "MD"]
    return subprocess.run(command, capture_output=True, text=True, env=os.environ)


def test_defect_the_check_script_has_a_message_for_a_file_it_cannot_read(tmp_path) -> None:
    write_homes(tmp_path, *HOMES)
    write_shops(tmp_path, {})
    next(tmp_path.rglob("MD_upgrade0.parquet")).write_bytes(b"cut off")
    found = _check(tmp_path)
    assert found.returncode == 1 and "Traceback" not in found.stderr


def test_defect_the_check_script_has_a_message_for_a_half_finished_download(tmp_path) -> None:
    write_homes(tmp_path, *HOMES)
    write_shops(tmp_path, {})
    for path in tmp_path.rglob("enumeration_dictionary.tsv"):
        path.unlink()
    found = _check(tmp_path)
    assert found.returncode == 1 and "Traceback" not in found.stderr


def test_defect_the_check_script_notices_a_table_changed_since_download(tmp_path) -> None:
    from microgrid.datasets.manifest import MANIFEST_NAME, build_manifest, write_manifest

    write_homes(tmp_path, *HOMES)
    write_shops(tmp_path, {}, {})
    write_manifest(build_manifest(tmp_path), tmp_path / MANIFEST_NAME, root=tmp_path)
    next(tmp_path.rglob("*G2400320_upgrade0.parquet")).unlink()  # a whole county is gone
    assert check_script.main(["--data-root", str(tmp_path), "--state", "MD"]) == 1


@pytest.mark.xfail(strict=True, reason="F2: fixed in a later story")
def test_defect_rounding_in_a_very_large_building_does_not_cost_the_model(tmp_path) -> None:
    """The four steps of ComStock model 89792 (Delaware, 4.97 GWh of gas a year) that begin at 2018-05-14 06:00, as NREL
    publishes them. One hour of 8,760 is 0.000005 kWh over what is allowed for rounding, and the model is refused."""
    df = h.frame("comstock")
    use = {u: h.column("comstock", "natural_gas", u) for u in (*h.COM_USES["natural_gas"], "total")}
    df[list(use.values())] = np.float32(0)
    steps = slice(12792, 12795)
    df.loc[steps, use["heating"]] = np.float32([19.277346, 15.219833, 11.135471, 594.061218])
    df.loc[steps, use["water_systems"]] = np.float32([7.132652, 4.887366, 6.315711, 7.877400])
    df.loc[steps, use["total"]] = np.float32([26.409998, 20.107199, 17.451183, 601.938782])
    reduce_file(tmp_path, df, "comstock")
