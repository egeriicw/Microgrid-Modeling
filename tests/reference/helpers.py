"""Made-up census files, laid out as the real ones are."""

from __future__ import annotations

import zipfile
from pathlib import Path

LINES = {
    "B25001": ["Total"],
    "B25002": ["Total:", "Occupied", "Vacant"],
    "B25024": ["Total:", "1, detached", "2"],
    "B25034": ["Total:", "Built 2014 or later", "Built 1939 or earlier"],
    "B25040": ["Total:", "Utility gas", "Electricity"],
}


def census(root: Path) -> Path:
    folder = root / "outside" / "census"
    folder.mkdir(parents=True, exist_ok=True)
    return folder


def write_table(root: Path, vintage: int, table: str, rows: dict[str, list[object]]) -> Path:
    """The newer format: one table per file, estimates and margins alternating."""
    header = ["GEO_ID"] + [f"{table}_{k}{n:03d}" for n in range(1, len(LINES[table]) + 1) for k in "EM"]
    lines = ["|".join(header)] + ["|".join([g, *(f"{v}|9" for v in values)]) for g, values in rows.items()]
    path = census(root) / f"acsdt5y{vintage}-{table.lower()}.dat"
    path.write_text("\n".join(lines) + "\n")
    return path


def write_lookup(root: Path, vintage: int) -> Path:
    """Where each table sits in the older format, and what its lines are called. Every table is in sequence 0007."""
    out, start = ["File ID,Table ID,Seq,Line,Start,Cells,x,Title,Subject"], 7
    for table, labels in LINES.items():
        out.append(f"ACSSF,{table},0007,,{start},{len(labels)} CELL{'S' if len(labels) > 1 else ''},,TITLE,Housing")
        out.append(f"ACSSF,{table},0007,,,,,Universe:  Housing units,")
        out += [f'ACSSF,{table},0007,{n},,,,"{label}",' for n, label in enumerate(labels, 1)]
        start += len(labels)
    path = census(root) / f"acs{vintage}_5yr_seq_lookup.txt"
    path.write_text("\n".join(out) + "\n")
    return path


def write_sequence(root: Path, vintage: int, state: str, rows: dict[str, dict[str, list[object]]]) -> None:
    """The older format: one file per state holding several tables. ``rows`` is GEOID -> table -> estimates."""
    write_lookup(root, vintage)
    folder = census(root) / f"seq{vintage}"
    folder.mkdir(exist_ok=True)
    geography, estimates = [], []
    for n, (geoid, tables) in enumerate(rows.items(), 1):
        record = [""] * 49
        record[4], record[48] = f"{n:07d}", geoid
        geography.append(",".join(record))
        cells = [tables.get(t, [""] * len(labels)) for t, labels in LINES.items()]
        estimates.append(f"ACSSF,{vintage}e5,{state},000,0007,{n:07d}," + ",".join(str(c) for t in cells for c in t))
    (folder / f"g{vintage}5{state}.csv").write_text("\n".join(geography) + "\n")
    with zipfile.ZipFile(folder / f"{vintage}5{state}0007000.zip", "w") as archive:
        archive.writestr(f"e{vintage}5{state}0007000.txt", "\n".join(estimates) + "\n")


def write_relationship(root: Path, pairs: list[tuple[str, str]]) -> Path:
    """The tract relationship file; ``pairs`` are (2020 code, 2010 code)."""
    text = "GEOID_TRACT_20|GEOID_TRACT_10|AREALAND_PART\n" + "".join(f"{new}|{old}|5\n" for new, old in pairs)
    path = census(root) / "tab20_tract20_tract10_natl.txt"
    path.write_text(text, encoding="utf-8-sig")
    return path


# County 39035: 000100 in both; 000200 (2010) was split into 000201 and 000202 (2020). County 39001: 000900 in both.
PAIRS = [
    ("39035000100", "39035000100"),
    ("39035000201", "39035000200"),
    ("39035000202", "39035000200"),
    ("39001000900", "39001000900"),
]


def write_city(root: Path, text: str | None = None) -> None:
    (root / "outside").mkdir(parents=True, exist_ok=True)
    (root / "outside" / "city.csv").write_text(
        text
        or "tract_geoid,note,land_share_2010,land_share_2020\n39035000100,x,1.0,0.9\n39035000200,x,0.5,\n"
        "39035000201,x,,1.0\n39035000202,x,,0.4\n"
    )


PLACES = """
version: 1
places:
  - {key: city, name: "City, OH", census_place: "3916000", tract_file: outside/city.csv}
  - {key: county, name: Some County, counties: ["39035"]}
  - {key: two, name: Two Counties, counties: ["39035", "39001"]}
"""


def write_places(root: Path, text: str = PLACES) -> None:
    (root / "outside").mkdir(parents=True, exist_ok=True)
    (root / "outside" / "places.yaml").write_text(text)
