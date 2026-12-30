# Mapping profiles: how to load a new data source

**What this is for:** a **mapping profile** is one YAML file (a plain-text settings format) that says how the columns
and values of one data source turn into [ontology](./ontology.md) concepts.

**Who needs it:** anyone loading a new source, for example a city's parcel file (a list of land lots and the buildings
on them).

Code: `src/microgrid/mapping/` (`profile.py` reads profiles, `importer.py` applies them). Two profiles ship with the
package, in `src/microgrid/mapping/profiles/`: `resstock_2025_release_1` and `comstock_2025_release_3`. They are the
best full-size examples.

## Running an import

There is no command-line tool for importing your own file yet. Use Python:

```python
from microgrid.mapping import import_file, load_profile
from microgrid.ontology import load_ontology

ontology = load_ontology()
profile = load_profile("town_parcels.yaml", ontology)
result = import_file("parcels.csv", profile, ontology)
print(result.report.summary())
result.table  # the imported table, in ontology terms
```

- `import_file` reads `.csv` and `.parquet` files only. `import_table` does the same for a table already in memory.
- Shipped profiles load by name with `load_shipped_profile(name)` from `microgrid.mapping.shipped`.
- One row comes out for each row in. Nothing is dropped.

**CSV files are read as text.** Only an empty cell counts as missing, so codes keep leading zeros and "NA" stays a
value. That means any value you list for a CSV column (in `values`, `missing_tokens`, `estimate_when` or `skip`) must
be written in quotes if it looks like a number.

## The top of a profile

| Key | Required | Meaning |
|---|---|---|
| `profile` | yes | The profile's name. |
| `profile_version` | yes | A whole number from 1 up. |
| `source` | yes | A small table describing the source, for example `{product: town parcels, release: 2024}`. |
| `ontology_version` | yes | Must equal the loaded ontology's version (now 1). |
| `unmapped_values` | yes | `fail`: any value that cannot be used stops the import. `report`: it becomes missing and is listed. |
| `fields` | yes | One rule per concept. May be `{}` if you only use patterns. |
| `family_patterns` | no | Rules for many energy columns at once. |

`unmapped_values` covers values that are not recognised, of the wrong type, too large, or outside the allowed range.

## Rules under `fields`

Each entry is `concept: {...}` and has exactly one of `from`, `constant` or `function`.

| Starts with | May also have |
|---|---|
| `from` | `unit`, `values`, `missing_tokens`, `estimate_when`, `default` with `default_is_estimate` |
| `constant` | `is_estimate` |
| `function` (needs `inputs`) | `args`, `unit`, `values`, `is_estimate`, `missing_tokens`, `estimate_when`, `default` with `default_is_estimate` |

### Rename: `from`

```yaml
floor_area: {from: AREA_SQFT}
```

Takes the column as it is. For a category, the source values must already be allowed values.

### Unit conversion: `unit`

```yaml
floor_area: {from: AREA_M2, unit: m2}
```

`unit` is the source's unit (for a function, the unit of its result). The value is converted to the concept's unit.
Names are case-sensitive.

| Kind | Unit names accepted |
|---|---|
| Area | `ft2`, `m2` |
| Energy | `kWh`, `MWh`, `kBtu`, `MMBtu`, `therm` |

A concept without a unit (such as `weight` or any category) cannot take `unit`. For a concept with a unit and no
conversions (`year`, `stories`, `dwelling units`), only that same name is accepted. If you give no unit for an area or
energy column, the report says the unit was assumed.

### Value translation: `values`

```yaml
heating_fuel: {from: HEAT, values: {Gas: natural_gas, Electric: electricity}}
```

A lookup from source values to allowed values. For category concepts only. Matching is exact: text matches text
including capitals and spaces, and a number never matches text. Put `"yes"`, `"no"`, `"on"` and `"off"` in quotes; without
them the profile is refused. The keys `true` and `false` without quotes are for a column of true/false values (a Parquet
file can have one); quote them for a column of text, such as any CSV column.

### Constant: `constant`

```yaml
sector: {constant: residential}
weight: {constant: 1, is_estimate: false}
```

The same value on every row, written in the concept's unit. `is_estimate` is optional.

### Function: `function`, `inputs`, `args`

```yaml
stories: {function: band_to_integer, inputs: [STORIES], args: {bands: {"10+": 10}}}
```

Calls one registered function (listed below) with the named columns. `args` holds its settings: plain values, one
small table, or a list of lists. A `values` table, if given, applies to the function's result.

### Default and its estimate flag: `default`, `default_is_estimate`

```yaml
dwelling_units: {from: UNITS, default: 1, default_is_estimate: true}
```

Fills rows where **every** input is missing. It does not replace a value that was not recognised. The two keys must be
given together, so you always state whether the filled value is a guess (`true`) or true by definition (`false`).

### Missing codes: `missing_tokens`

Values that really mean "no data". Two forms:

```yaml
# one list, applied to every input
year_built: {from: YEAR_BUILT, missing_tokens: ["0", "9999"]}
```

```yaml
# one list per input column
dwelling_units:
  function: first_non_missing
  inputs: [UNITS_A, UNITS_B]
  missing_tokens: {UNITS_A: ["0"], UNITS_B: ["-9999"]}
```

The report counts how many values were removed. The same value cannot be in both `values` and `missing_tokens` of a
`from` rule.

### Marking estimates: `estimate_when`

```yaml
stories: {function: band_to_integer, inputs: [STORIES], args: {bands: {"10+": 10}}, estimate_when: ["10+"]}
```

Rows whose source holds one of these values are flagged as estimates. For `first_non_missing` and
`first_informative`, only the input that actually supplied the result counts. It cannot be combined with
`is_estimate: true`, and a value cannot also be a missing code for every input.

**The estimate flag.** If any row of a concept is filled by a default or estimated, the output has a second column,
`<concept>__estimated` (true or false), after it. It is true only where the value is an estimate, so a column filled by
a `default_is_estimate: false` default has all-false flags there.

## Energy columns: `family_patterns`

When energy columns differ only by fuel and end use in their names, one pattern covers them all.

```yaml
family_patterns:
  - family: annual_energy
    from: "UTIL_{fuel}_{end_use}_KWH"
    unit: kWh
    fuels: {ELEC: electricity, GAS: natural_gas}
    end_uses: {TOTAL: total}
    unmapped_fields: fail
    absent_pairs: report
    ignore: [UTIL_ELEC_JAN_KWH]
```

| Key | Required | Meaning |
|---|---|---|
| `family` | yes | The concept family (`annual_energy`). |
| `from` | yes | Column name shape, with `{fuel}` and `{end_use}` once each, separated by other text. |
| `unit` | yes | Unit of the columns. |
| `fuels` | yes | Text in the column name → ontology fuel. |
| `end_uses` | yes | Text in the column name → ontology end use. |
| `unmapped_fields` | yes | What to do with a column that fits the shape but is not in the two tables: `fail` or `report`. |
| `ignore` | no | Columns that fit the shape and are left out on purpose. Each must exist in the source. |
| `absent_pairs` | no | What to do when the tables cover a column the source lacks: `fail` or `report` (the default). |
| `missing_tokens` | no | A list only (no per-column form). |

Only fuel and end-use combinations that exist in the ontology are looked for. The import also stops if the pattern
matches no column, or if a listed fuel or end use matches no column. A concept cannot have a rule in both `fields` and
a pattern.

## Registered functions

A profile can name only these (`src/microgrid/mapping/functions.py`).

| Function | Inputs | `args` | What it does |
|---|---|---|---|
| `first_non_missing` | one or more | none | The first input that has a value, in the order listed. |
| `first_informative` | one or more | `skip`: one list per input, `[]` if none | The first input that is not missing and not in its skip list. |
| `sum_fields` | one or more | `missing_as_zero`: `true` or `false` (default `false`) | Adds the inputs. A row with any part missing has no sum, unless `missing_as_zero` is true. |
| `band_to_integer` | one | `bands`: table of band text → whole number | Whole numbers pass through; named bands become the given number. |
| `code_from_template` | one (text) | `template` | Picks digits out of a fixed-format code. `#` keeps a digit, `?` drops a digit, other characters must appear as written. `X##-###` turns `X01-002` into `01002`. |
| `swap_parts` | one (text) | `separator` | Changes over the two parts of a text: with ", ", "OH, Cleveland" becomes "Cleveland, OH". Text without exactly two parts gives no value. |
| `whole_number_to_text` | one | none | Writes a whole number as text (`7` and `7.0` become `"7"`). Digit-only text stays as is. A decimal number too large to be exact gives no value. |

When a function cannot make sense of a value it returns nothing, and the import stops or reports the row (by
`unmapped_values`). For `sum_fields`, a row with only some parts missing (and the rest good) is instead counted as
"partly missing" and does not stop the import. A sum's allowed range is checked on the total, not on each part.

### Adding a function

By code change with a test, never from a profile. A profile cannot contain code.

1. Write the failing test in `tests/mapping/test_functions.py`.
2. In `functions.py`, add the function with `@transform("name")`. It takes one column per input plus the `args` as
   keyword arguments and returns one column with the same rows in the same order.
3. It must return a missing value where it cannot interpret an input (never guess), must not fill a row whose inputs
   are all missing, and must accept empty columns (loading a profile calls it once with no rows).

`transform` also has two optional settings: `usable_part` (for functions that need every input) and `picks` (for
functions that pass one input through, so estimate flags follow the right column).

## The import report

`result.report` describes what happened. `summary()` gives readable text; `to_dict()` gives plain data for saving as
JSON. The import does not write a file itself.

| Part | Contents |
|---|---|
| Header | Profile name and version, source, ontology version, rows in, rows out. |
| `concepts` | Per concept: rule, source columns, units (and whether assumed), present, missing, filled by default, estimated, removed by missing codes, partly missing. |
| `problems` | Each value that could not be used, with its count. Those rows are now missing. |
| `never_seen` | Missing codes or `estimate_when` values you listed that never occurred (worth checking for typos). |
| `notes` | Things the import leaves as they are, such as rounding of decimal text. |
| `absent_pairs`, `unmapped_fields`, `ignored_fields` | Family pattern findings. |
| `unused_fields` | Every source column no rule used. |

`to_dict()` shortens long lists (20 distinct bad values per concept and kind, 50 unused column names) and says how much
was left out. When an import stops, the error is a `MappingError`; for bad values its `problems` attribute lists them
all.

## Common mistakes and what happens

**Refused when the profile is loaded**

| Mistake | Why it is refused |
|---|---|
| Unquoted number with a leading zero (`010`, `08`) or a `0x`, `0b`, `0o` prefix | YAML may read it as a different number (`010` as 8). Quote it if it is a code. |
| Unquoted number with `_` or `:` (`15_25`, `1:30`) | YAML reads `15_25` as 1525 and `1:30` as 90. |
| Unquoted `yes`, `no`, `true`, `false`, `on`, `off` in a `missing_tokens`, `estimate_when` or `skip` list | YAML reads them as true/false, not as text. |
| Unquoted `yes`, `no`, `on`, `off` as a key, as in a `values` table | YAML reads them as true/false, which never match the text in your file. |
| An unknown key, a key written twice, or a YAML merge key (`<<`) | A typo would otherwise be ignored. |
| Unknown concept, function, argument or unit; a `values` target that is not allowed; `default` or `constant` that does not fit | It could never work. |
| `default` without `default_is_estimate` | Guesses must be declared. |

> **Watch out:** as a **key** in a `values` table, unquoted `true` or `false` is **not** refused, because it can match a
> column of true/false values. It does not match text: for a CSV, write `"true":` and `"false":`. If you forget, the import
> says that `'true'` is not in the values table.

**Refused when the file is imported**

| Mistake | Why |
|---|---|
| A column named in the profile is not in the file, or a used column name appears twice | The import cannot be trusted. |
| A number listed as a missing code, `estimate_when` value or `skip` value while the column holds it as **text** (`-9999` against `"-9999"`) | It would never match, silently. Quote it. |
| Pattern problems (see above) | |
| A value that cannot be used, when `unmapped_values: fail` | Nothing is dropped silently. |

## A complete example

An imaginary town parcel file, `parcels.csv`, with these columns: `USE_CLASS`, `USE_CODE`, `GROSS_AREA_M2`,
`STORIES`, `YEAR_BUILT`, `UNITS_ASSESSOR`, `UNITS_PERMIT`, `HEAT_FUEL`, `COUNTY_FIPS`, `UTIL_ELEC_TOTAL_KWH`,
`UTIL_GAS_TOTAL_KWH`, `UTIL_ELEC_JAN_KWH`.

This example has been run on a small made-up file with these columns (2026-12-28), and it imports.

```yaml
profile: town_parcels
profile_version: 1
source: {product: town parcels, release: 2024}
ontology_version: 1
unmapped_values: report        # list bad values rather than stop; use fail once the file is understood

fields:
  # Translate the town's codes. The keys are quoted because a CSV is read as text.
  sector: {from: USE_CLASS, values: {R: residential, C: commercial}}
  building_use:
    from: USE_CODE
    values:
      "101": single_family_detached
      "102": single_family_attached
      "401": office
      "402": retail
      "999": other

  # Square meters in, square feet out. A zero area means "not recorded" here.
  floor_area: {from: GROSS_AREA_M2, unit: m2, missing_tokens: ["0"]}

  # "10+" is a band: use 10 and mark it as an estimate.
  stories:
    function: band_to_integer
    inputs: [STORIES]
    args: {bands: {"10+": 10}}
    estimate_when: ["10+"]

  year_built: {from: YEAR_BUILT, missing_tokens: ["0"]}

  # Assessor's count first, then the permit's. If neither, assume one unit and flag it.
  dwelling_units:
    function: first_non_missing
    inputs: [UNITS_ASSESSOR, UNITS_PERMIT]
    missing_tokens: {UNITS_ASSESSOR: ["0"]}
    default: 1
    default_is_estimate: true

  heating_fuel:
    from: HEAT_FUEL
    values: {Electric: electricity, Gas: natural_gas, Oil: fuel_oil, None: none}

  # Each row is one real building.
  weight: {constant: 1}

  location_state: {constant: MD}          # the town's state
  location_county: {from: COUNTY_FIPS}    # text in a CSV, so leading zeros survive

family_patterns:
  - family: annual_energy
    from: "UTIL_{fuel}_{end_use}_KWH"
    unit: kWh
    fuels: {ELEC: electricity, GAS: natural_gas}
    end_uses: {TOTAL: total}
    unmapped_fields: fail
    ignore: [UTIL_ELEC_JAN_KWH]           # a monthly part of the total
```

Note that `weight` here counts buildings. A source's rows may mean something different from ResStock's or ComStock's,
so decide what one row is before comparing imports.
