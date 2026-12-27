"""What utilities sold, by state, from made-up EIA files."""

from __future__ import annotations

import hashlib

import pytest

from microgrid.reference import MissingFileError, ReferenceDataError, utility_sales
from tests.reference.helpers import write_power, write_seds

BOOK, SEDS = "outside/eia/sales_annual_a.xlsx", "outside/eia/Complete_SEDS.csv"


@pytest.fixture
def root(tmp_path):
    write_power(tmp_path)
    write_seds(tmp_path)
    return tmp_path


def test_the_four_figures_in_kwh(root):
    sales = utility_sales("MD", 2018, root)
    assert (sales.state, sales.year) == ("MD", 2018)
    assert sales.kwh("residential", "electricity") == 2_000_000 * 1000
    assert sales.kwh("commercial", "electricity") == 4_000_000 * 1000
    # 100 million cubic feet at 1,000 Btu each is 1e11 Btu
    assert sales.kwh("residential", "natural_gas") == pytest.approx(1e11 / 3412.14)
    assert sales.kwh("commercial", "natural_gas") == pytest.approx(0.5e11 / 3412.14)
    assert [(s.sector, s.fuel) for s in sales.sales] == [
        ("residential", "electricity"),
        ("residential", "natural_gas"),
        ("commercial", "electricity"),
        ("commercial", "natural_gas"),
    ]


def test_the_year_asked_for_is_the_one_read(root):
    assert utility_sales("OH", 2018, root).kwh("residential", "electricity") == 5e9
    write_seds(root, year=2019)  # holds 2018 as well, with other figures
    with pytest.raises(ReferenceDataError, match="NGRC"):  # which do not agree with each other
        utility_sales("OH", 2018, root)


def test_each_figure_says_where_it_comes_from(root):
    sales = utility_sales("MD", 2018, root)
    for sale in sales.sales:
        path = BOOK if sale.fuel == "electricity" else SEDS
        assert sale.source.path == path
        assert sale.source.sha256 == hashlib.sha256((root / path).read_bytes()).hexdigest()
    by = {(s.sector, s.fuel): s for s in sales.sales}
    assert "Total Electric Industry" in by["commercial", "electricity"].source.table
    assert "NGRCP" in by["residential", "natural_gas"].source.table
    assert "NGCCP" in by["commercial", "natural_gas"].source.table
    gas = by["residential", "natural_gas"]
    assert (gas.published, gas.published_unit, gas.thousand_btu_per_cubic_foot) == (100.0, "million cubic feet", 1.0)
    power = by["residential", "electricity"]
    assert (power.published, power.published_unit, power.thousand_btu_per_cubic_foot) == (2e6, "MWh", None)


@pytest.mark.parametrize("name", [BOOK, SEDS])
def test_a_missing_file_is_named(root, name):
    (root / name).unlink()
    with pytest.raises(MissingFileError, match=name):
        utility_sales("MD", 2018, root)


@pytest.mark.parametrize("state, year", [("VA", 2018), ("MD", 2030)])
def test_a_state_or_year_that_the_files_do_not_hold_names_the_file(root, state, year):
    with pytest.raises(MissingFileError, match=f"{BOOK}.*{state}.*{year}"):
        utility_sales(state, year, root)


def test_a_state_only_in_the_electricity_file(root):
    write_power(root, {"VA": (1, 1)})
    with pytest.raises(MissingFileError, match=f"{SEDS}.*VA.*2018"):
        utility_sales("VA", 2018, root)


def test_a_misspelt_state_is_refused(root):
    with pytest.raises(ReferenceDataError, match="two-letter"):
        utility_sales("Maryland", 2018, root)


@pytest.mark.parametrize("bad", [0, -5, None, "n/a", "nan", "inf"])
def test_sales_that_are_not_a_positive_number_are_refused(root, bad):
    write_power(root, {"MD": (bad, 1)})
    with pytest.raises(ReferenceDataError, match="sales_annual_a.xlsx"):
        utility_sales("MD", 2018, root)


@pytest.mark.parametrize("bad", [0, -5, '""', "n/a", "nan", "inf"])
def test_gas_that_is_not_a_positive_number_is_refused(root, bad):
    write_seds(root, {("NGCCP", "MD"): bad})
    with pytest.raises(ReferenceDataError, match="Complete_SEDS.csv"):
        utility_sales("MD", 2018, root)


def test_gas_that_disagrees_with_eias_own_btu_is_refused(root):
    write_seds(root, {("NGCCB", "MD"): 51.0})
    with pytest.raises(ReferenceDataError, match="NGCCB"):
        utility_sales("MD", 2018, root)


def test_files_that_are_not_what_they_should_be_are_refused(root):
    (root / SEDS).write_text("<html>Request Rejected</html>\n")
    with pytest.raises(ReferenceDataError, match="Complete_SEDS.csv"):
        utility_sales("MD", 2018, root)
    (root / BOOK).write_text("<html>Request Rejected</html>\n")
    with pytest.raises(ReferenceDataError, match="sales_annual_a.xlsx"):
        utility_sales("MD", 2018, root)


def test_a_workbook_with_other_columns_is_refused(root):
    import openpyxl

    book = openpyxl.load_workbook(root / BOOK)
    book.active["D3"] = "Thousand MWh"
    book.save(root / BOOK)
    with pytest.raises(ReferenceDataError, match="columns"):
        utility_sales("MD", 2018, root)
    book.active.title = "Other"
    book.save(root / BOOK)
    with pytest.raises(ReferenceDataError, match="Total Electric Industry"):
        utility_sales("MD", 2018, root)
