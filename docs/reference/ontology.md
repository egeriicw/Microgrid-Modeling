# The ontology: one common vocabulary for buildings

**What this is for:** data about buildings comes from many places, and each names things its own way. The **ontology**
is the project's one list of building facts (called **concepts**), each with a fixed name, unit and set of allowed
values. Any data source that is translated into these concepts can be loaded and compared.

**Who needs it:** anyone reading imported data, or writing a [mapping profile](./mapping-profiles.md) (the file that
translates one data source into these concepts). Project terms are in the [glossary](../domain-glossary.md).

The current definition is [`src/microgrid/ontology/ontology.yaml`](../../src/microgrid/ontology/ontology.yaml),
version 1. If this page and that file differ, the file is right.

**The version.** Mapping profiles and [saved stock tables](../runbooks/download-nrel-data.md#5-keep-the-stock-table-in-one-file)
name the version they were made with, and another version is refused. Raise it whenever an existing concept changes its
meaning, unit or allowed values, or goes away. The `hourly_energy` family was added without raising it, because nothing
that existed changed.

Two public data sources are referred to throughout. **ResStock** (homes) and **ComStock** (commercial buildings) are
simulated building datasets from NREL, the US National Renewable Energy Laboratory.

## How to read `ontology.yaml`

The file has `version`, a list of `concepts`, and a list of `families` (groups of similar concepts).

| Key on a concept | Meaning |
|---|---|
| `key` | The concept's fixed name, used in code and profiles. |
| `label` | Plain-language name. |
| `dtype` | Data type: `category` (one of a fixed list), `number`, `integer` (whole number), `code` (text such as a census code, where leading zeros matter) or `text`. |
| `unit` | Unit, or `null` for none. |
| `allowed_values` | The list a category may take. |
| `definitions` | What an allowed value means, where the name alone is unclear. |
| `description` | Notes and warnings. |
| `links` | Which NREL source fields carry the concept, per product (`resstock`, `comstock`). `bedes` is for the US Department of Energy's standard building terms; it is empty until terms are checked. |
| `basis` | What one row's value describes in each product: one `dwelling_unit` (a single home) or the whole `building`. |
| `minimum`, `maximum` | Smallest and largest allowed value, in the concept's unit. |

When a product needs more than one field for a concept, `links` says how they combine: `sum` (add them),
`first_present` (take the first that says something about the concept) or `split` (the field also holds another
concept). The links describe the sources. The translation itself is done by the mapping profiles.

## Concepts

"Basis" shows ResStock / ComStock. "none" means that product has no linked field.

| Key | Label | Type | Unit | Range | Basis | Allowed values |
|---|---|---|---|---|---|---|
| `model_id` | Model identifier | text | none | | dwelling_unit / building | |
| `sector` | Sector | category | none | | not set (a constant in each profile) | `residential`, `commercial` |
| `building_use` | Building use | category | none | | building / building | `single_family_detached`, `single_family_attached`, `multifamily_2_to_4`, `multifamily_5_plus`, `mobile_home`, `office`, `retail`, `grocery`, `school`, `warehouse`, `health_care`, `lodging`, `food_service`, `other` |
| `floor_area` | Floor area | number | ft2 | 0 or more | dwelling_unit / building | |
| `dwelling_units` | Dwelling units in the building | integer | dwelling units | 1 or more | building / none | |
| `stories` | Stories above ground | integer | stories | 1 or more | building / building | |
| `year_built` | Year built | integer | year | 1600 to 2100 | none / building | |
| `vintage` | Construction period | category | none | | building / building | `before_1960`, `1960s`, `1970s`, `1980s`, `1990s`, `2000_or_later` |
| `heating_fuel` | Main heating fuel | category | none | | dwelling_unit / building | `electricity`, `natural_gas`, `fuel_oil`, `propane`, `wood`, `district_heating`, `other`, `none` |
| `heating_system` | Main heating system | category | none | | dwelling_unit / building | `heat_pump`, `furnace`, `boiler`, `electric_resistance`, `district_heating`, `other`, `none` |
| `cooling_system` | Main cooling system | category | none | | dwelling_unit / building | `central_ac`, `room_ac`, `heat_pump`, `chiller`, `district_cooling`, `other`, `none` |
| `water_heating_fuel` | Water heating fuel | category | none | | dwelling_unit / building | `electricity`, `natural_gas`, `fuel_oil`, `propane`, `wood`, `solar_thermal`, `district_heating`, `other`, `none` |
| `tenure` | Tenure | category | none | | dwelling_unit / none | `owner`, `renter`, `vacant`, `unknown` |
| `location_state` | State (two-letter abbreviation) | code | none | | building / building | |
| `location_county` | County (five-digit census code) | code | none | | building / building | |
| `location_puma` | Census microdata area (seven digits) | code | none | | building / building | |
| `location_tract` | Census tract (eleven digits) | code | none | | none / building | |
| `location_place` | City or town, written `Cleveland, OH` | text | none | | building / none | |
| `weight` | Weight: how many real ones a row stands for | number | none | 0 or more | dwelling_unit / building | |

A **census microdata area** (PUMA, Public Use Microdata Area) is a census geography. A **census tract** is a smaller
one.

### What the heating and cooling values mean

These are sorted by **how** heat or cooling is made, not by what the equipment is called.

| Value | Meaning |
|---|---|
| `heat_pump` (heating) | Moves heat from air, water or the ground, with or without backup heat. |
| `furnace` | Burns fuel to heat air. Includes fuel-fired wall and floor furnaces. |
| `boiler` | Burns fuel to heat water or steam. Includes one boiler shared by several dwelling units. |
| `electric_resistance` | Turns electricity straight into heat: baseboards, electric furnace, electric wall furnace, electric boiler, electric coil in a packaged unit. |
| `district_heating` | Heat bought from a plant that serves many buildings. |
| `central_ac` | Air conditioner (direct expansion, meaning refrigerant cools the air) serving a whole home or zone through ducts or a rooftop unit. |
| `room_ac` | The same kind of cooling, in the room it cools: window unit or packaged terminal unit. |
| `heat_pump` (cooling) | A heat pump that also cools. |
| `chiller` | Makes chilled water in the building. Includes one chiller shared by several dwelling units. |
| `district_cooling` | Chilled water bought from a plant that serves many buildings. |

## The `annual_energy` family

A **family** is a set of concepts that share a meaning and differ only by fuel and end use (what the energy is used
for). `annual_energy` is site energy (energy used at the building) in one year, for one row, **before** weighting.

- Keys are formed as `annual_energy.<fuel>.<end_use>`, for example `annual_energy.electricity.heating`.
- Type `number`, unit kWh. Both products publish every fuel in kWh.
- Minimum 0, except `annual_energy.electricity.net`, `annual_energy.electricity.pv` and
  `annual_energy.all_fuels.net`, which can be negative because of solar. Solar generation (`pv`) is negative.
- Basis: ResStock per dwelling unit, ComStock per building.

Only the combinations below exist.

| Fuel key | End-use keys that exist |
|---|---|
| `electricity` | `total`, `net`, `purchased`, `pv`, `heating`, `heating_fans_pumps`, `heating_hp_backup_fans_pumps`, `cooling`, `cooling_fans_pumps`, `fans`, `pumps`, `heat_rejection`, `heat_recovery`, `mechanical_ventilation`, `water_heating`, `water_heating_solar_thermal`, `lighting_interior`, `lighting_exterior`, `lighting_garage`, `interior_equipment`, `plug_loads`, `refrigeration`, `refrigerator`, `freezer`, `range_oven`, `dishwasher`, `clothes_washer`, `clothes_dryer`, `television`, `ceiling_fan`, `well_pump`, `pool_heater`, `pool_pump`, `spa_heater`, `spa_pump`, `ev_charging` |
| `natural_gas` | `total`, `heating`, `water_heating`, `lighting`, `interior_equipment`, `range_oven`, `grill`, `fireplace`, `clothes_dryer`, `pool_heater`, `spa_heater` |
| `fuel_oil` | `total`, `generators`, `heating`, `water_heating` |
| `propane` | `total`, `generators`, `heating`, `water_heating`, `range_oven`, `clothes_dryer` |
| `district_heating` | `total`, `heating`, `water_heating` |
| `district_cooling` | `total`, `cooling` |
| `other` | `total` |
| `all_fuels` | `total`, `net` |

`net` is the total minus on-site generation. `purchased` is what was bought from the grid. `hp_backup` is heat pump
backup heat.

Some end uses exist in only one product (for example `refrigeration` is ComStock only, `plug_loads` is ResStock
only). The two products share a key only where they measure the same thing.

## The `hourly_energy` family

The same energy, hour by hour: the columns of the [hourly store](./hourly-profiles.md).

- Keys are formed as `hourly_energy.<fuel>.<end_use>`. Type `number`, unit `kWh per hour`: the energy used in one hour.
- Each figure is for the hour that **begins** at the time shown, in Eastern Standard Time all year, as stored. It is
  for one simulated model, **not** multiplied by its weight.
- Basis: ResStock per dwelling unit, ComStock per building.
- Minimum 0, except `electricity.net` and `electricity.pv`. Solar generation (`pv`) is never above 0.

| Fuel key | End-use keys that exist |
|---|---|
| `electricity` | `total`, `heating`, `cooling`, `water_heating`, `other_uses`, `net`, `pv` |
| `natural_gas` | `total`, `heating`, `water_heating`, `other_uses` |
| `fuel_oil`, `propane` | `total` |
| `district_heating`, `district_cooling` | `total` (ComStock only) |

Each concept names its **counterpart**, the `annual_energy` concept with the same fuel and end use, and means the same.
`other_uses` has none. It is the fuel's total minus the end uses listed in its `total_minus`: heating, cooling and water
heating for electricity; heating and water heating for gas.

These concepts have no `links`, because NREL's annual files have no such fields. The hourly reader takes units and
definitions from here, and refuses to run if the store's columns and this family differ.

## Warnings before you use the numbers

| Warning | What it means for you |
|---|---|
| **The two products count different things.** | A ResStock row is a dwelling unit: its `weight` counts dwelling units and its `floor_area` is one unit's. A ComStock row is a building: its `weight` counts buildings and its `floor_area` is the whole building. Never add the two weights as a building count. Multiply floor area by weight before comparing. |
| **ResStock mixes bases in one row.** | `building_use`, `stories`, `vintage`, `dwelling_units` and location describe the building; floor area, fuels, systems, tenure, energy and weight describe one dwelling unit. |
| **ComStock rows repeat.** | One simulated model appears once per census tract, each row with its own weight. Rows are not independent samples. Count distinct `model_id` values for sample size. |
| **`model_id` is not unique across products.** | The two products number their models separately. Use it together with the product. |
| **Space heating includes heat pump backup** in both products, but not fans and pumps. | ResStock reports backup separately; the profile adds it in. |
| **Wood has no energy.** | ResStock publishes no energy for wood or "Other Fuel", so `all_fuels` understates homes heated that way. |
| **Electric furnaces and boilers are `electric_resistance`.** | `furnace` and `boiler` mean fuel is burned. |
| **One ComStock exception.** | Rows whose system is "PVAV with gas heat with electric reheat" are `furnace` (NREL's label), but the profile's comment says about 70% of their heating energy is the electric reheat. |
| **`stories` can be a placeholder.** | ComStock's bands "15_25" and "over_25" become 20 and 30. The shipped profile marks those rows as estimates. |
| **`vacant` tenure.** | ResStock's "Not Available" is exactly the vacant units. `unknown` is for sources that do not say. |
| **Census tracts may mix years.** | ComStock's tract codes appear to mix 2010 and 2020 tracts (unverified). Check for codes that do not match before joining them to a tract table. |
| **Location is where the building is.** | The ComStock profile uses `in.state` and the `in.nhgis_*` fields, never `in.as_simulated_*` (where the model was first run). |
| **Many homes have no `location_place`.** | NREL names only larger places. Homes in any other place ("In another census Place") or outside every place ("Not in a census Place") are missing here: 62% to 80% of dwelling units in MD, PA, VA and OH. Missing does not mean rural. |
| **`location_place` is ResStock only.** | ComStock has county and tract but no city, and a city can be part of a county (Cleveland is about a third of Cuyahoga County's dwelling units). Selecting commercial buildings by city needs a list of the city's tracts from outside. |
| **A place name can cover two places.** | "Woodlawn, MD" has rows in Baltimore County and Prince George's County. Check the county as well. |
| **Vintage bands are coarse.** | The two products split years before 1960 and after 1999 differently, so those are merged. |

## How to add a concept

Edit `ontology.yaml`. The loader (`src/microgrid/ontology/loader.py`) is strict and refuses the whole file if any rule
is broken.

**Rules for any concept**

- `key`, `label`, `dtype`, `unit` are required. Optional: `allowed_values`, `definitions`, `description`, `links`,
  `basis`, `minimum`, `maximum`. Unknown keys are refused.
- `key` is lower case letters, digits and underscores, starting with a letter. No two concepts or families share one.
- Text must be non-empty, without leading or trailing spaces.
- A YAML key written twice is refused, and so are YAML merge keys (`<<`).

**Categories**

- A category needs a non-empty `allowed_values` list and cannot have a unit.
- Two values that look the same (differing only in capitals, spacing or invisible characters) are refused.
- `allowed_values` and `definitions` are for categories only. `definitions` may only name allowed values.

**Limits**

- `minimum` and `maximum` are for `number` and `integer` only; whole numbers for `integer`; `minimum` cannot exceed
  `maximum`.

**Links and basis**

- One field for a product is written as a list: `resstock: [field]`.
- Several fields need `{relation: sum | first_present, fields: [...]}` with at least two fields. `split` needs exactly
  one.
- `basis` is required for exactly the products that are linked, and each value is `dwelling_unit` or `building`.

**Families**

- A family needs `key`, `label`, `dtype` (`number` or `integer`), `unit`, `fuels`, `end_uses`, `members`, and either
  `source_units` or `counterpart`.
- Each member names a `fuel` and `end_use` from the family's lists. Every listed fuel and end use must be used.
- With `source_units`, members have `links`. One source field cannot be counted by two members.
- With `counterpart` (the key of a family listed earlier), members have no `links`. A member that the counterpart also
  has means the same. Any other member needs `total_minus`, the end uses it leaves out of its fuel's total. Products and
  basis follow from the counterpart, and `basis` must agree with them.
- A member can set its own `minimum` or `maximum`, or lift the family's with `null`.

**Also required**

- Write the test first. Tests under `tests/ontology/` keep a copy of the shipped concepts, allowed values and links,
  so they need updating.
- A link does not map anything by itself. If you link a concept to ResStock or ComStock, add the rule to the shipped
  profile too (`tests/mapping/test_shipped_profiles.py` checks that every linked concept is mapped).
- The design rule is to add a concept only when a stage of the project needs it
  ([`stage-1-design.md`](../stage-1-design.md) section 4).
