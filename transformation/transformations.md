# Transformation Layer (dbt)

Technical documentation of the dbt project in `transformation/`, which turns the raw tables loaded by the ingestion framework into analytical tables for Power BI.

## 1. Introduction

The platform has three layers:

| Layer | Owner | Where it lives |
|---|---|---|
| Ingestion and profiling | [`i_p_f_w`](../i_p_f_w.md) | PostgreSQL schemas `raw_data` (faithful copies of source files, mostly text) and `data_profiling` (quality profile of each raw table) |
| **Transformation** | **dbt (this document)** | Schemas `staging`, `intermediate`, `cleaned_data` in the same database (`humanitarian_db`) |
| Analytics | Power BI | Reads the dbt marts |

The raw layer is deliberately untyped and uncleaned: ingestion states that typing, cleaning and deduplication belong to dbt staging. dbt therefore carries all the SQL logic between `raw_data` and reporting: type conversion, column standardization, JIAF-specific reshaping, dimension and fact construction, and the tests around them. dbt runs inside PostgreSQL, so models are SQL files that are versioned, dependency-ordered through `ref()` / `source()`, tested and documented from YAML.

One property is specific to this project: the common staging models are **driven by the profiling results**. At compile time the staging macros read `data_profiling` to decide which raw columns may be staged. The transformation layer therefore requires a completed `i_p_f_w` profiling run before it can compile (see [section 9](#9-transformation-workflow)).

## 2. Transformation Architecture

```mermaid
flowchart LR
    SRCY["sources.yml"]

    subgraph SRC["PostgreSQL sources"]
        RAW["raw_data<br/>17 tables"]
        PROF["data_profiling<br/>column_profile, profile_issue,<br/>profile_run, spatial_profile"]
    end

    subgraph STG["Staging - views, schema staging"]
        SC["stg_common_*<br/>17 profile-driven models"]
        SH["stg_jiaf_* and stg_ssd_*<br/>handwritten models"]
        AUD["stage_common_audit<br/>table"]
    end

    subgraph INT["Intermediate - views, schema intermediate"]
        IJ["int_jiaf_2025<br/>int_jiaf_2026"]
    end

    subgraph MART["Marts - tables, schema cleaned_data"]
        DIM["5 dimension models"]
        FACT["6 fact models"]
    end

    BI["Power BI"]
    MAC["Macros"]
    TST["dbt tests"]

    SRCY -.->|"declares"| SRC
    RAW --> SC
    RAW --> SH
    RAW -->|"fact_funding_requirements only"| FACT
    PROF -.->|"column decisions at compile time"| SC
    SH -->|"stg_jiaf_*"| IJ
    SC -->|"dim_locations"| DIM
    SC -->|"fact_funding, fact_ssd_population"| FACT
    IJ -->|"dim_population, dim_severity"| DIM
    IJ -->|"JIAF facts"| FACT
    DIM -->|"funding, sector, population keys"| FACT
    DIM --> BI
    FACT --> BI

    MAC -.->|"used by"| SC
    MAC -.->|"used by"| SH
    MAC -.->|"used by"| AUD
    MAC -.->|"used by"| IJ
    TST -.->|"validate"| STG
    TST -.->|"validate"| INT
    TST -.->|"validate"| MART
```

**How to read it.** Solid arrows are model dependencies expressed with `source()` or `ref()`; data moves left to right from PostgreSQL sources to Power BI. Dotted arrows are not processing stages: `sources.yml` declares the source tables, macros are code that models call while compiling, profiling results influence the common staging macros at compile time, and tests are checks run against models and sources. Two details the picture compresses:

- `stg_ssd_*` and `stg_common_jiaf_*` have no downstream marts. The `stg_ssd_*` models are used by tests and relationship checks, and `stg_common_jiaf_*` by the row-parity test and the audit model. The intermediate JIAF models read the handwritten `stg_jiaf_*` models.
- `fact_funding_requirements` reads the raw source directly (see [section 5](#5-marts-layer)).

### Schemas and materialization

Set in `dbt_project.yml`; `generate_schema_name` uses a custom schema name as-is instead of prefixing the target schema.

| Folder | Materialization | Schema |
|---|---|---|
| `models/staging` | view | `staging` |
| `models/intermediate` | view | `intermediate` |
| `models/marts` (including `dimensions/` and `facts/`) | table | `cleaned_data` |

Exceptions set in the model itself: `stage_common_audit` is a table (in `staging`); `fact_jiaf`, `fact_ssd_population_2025_2026` repeat the table setting explicitly.

## 3. Staging Layer

Staging is the only layer that reads `raw_data` (with one exception in the marts). It standardizes shape and types so that later models never deal with raw text columns, embedded header rows or inconsistent names. There are three kinds of staging model.

### 3.1 Common staging: `stg_common_<dataset>` (17 models)

One view per raw table (all 17 declared tables), each a single call:

```sql
{{ stage_common('ssd_admin2') }}
```

`stage_common` plans the select from the **latest completed profiling run** of the table: which columns are staged, which are excluded and why, which strings are converted to `numeric`, `date` or `timestamp`, and what the output names are. Conversions are all-or-nothing per column. Each view also carries `_source_table` and `_profile_run_id` lineage columns. Spatial columns are excluded and left to specialized staging.

The full decision rules (issue-based blocking, identifier and leading-zero preservation, verification scan, naming, audit records) are in [common_staging.md](common_staging.md) and are not repeated here. Two points to read it with:

- The macro renames columns whose standardized names collide to `standardized_column_1`, `standardized_column_2`, and so on. It raises an error only if a renamed alias still collides. `common_staging.md` section 6 describes a compile error instead.
- `common_staging.md` describes the common path. JIAF tables go through the JIAF context below.

### 3.2 JIAF staging

The two JIAF raw tables (`jiaf_south_sudan_2025`, `jiaf_south_sudan_2026`) are spreadsheet exports: the column names are placeholders (`unnamed_N`, plus a few partly filled headers) and the real header is the first data row. They are handled in two parallel ways:

| Path | Models | How it works | Consumed by |
|---|---|---|---|
| Profile-driven | `stg_common_jiaf_south_sudan_2025/2026` | `stage_common_jiaf_plan` verifies there is exactly one embedded header row (`unnamed_2 = 'Admin 1 P-Code'`), renames every raw column through `jiaf_source_mapping()` for the table's year, excludes ingestion-metadata columns, filters the header row out, and passes this context to the same `stage_common_plan` used everywhere else. Compilation fails if a header has no mapping entry or a mapped column is missing. | Row-parity test and `stage_common_audit` only |
| Handwritten | `stg_jiaf_south_sudan_2025/2026` | Selects by raw column position (`unnamed_N`), renames to the standard names (`adm2_pcode`, `pin_*`, `final_pin`), converts numbers with `safe_numeric`, drops the header row. The 2026 model also drops rows without an ADM2 code. | `int_jiaf_2025/2026` |

The positional mapping is documented per column in the YAML (`meta.source_column`). The 2026 YAML states that its column mapping was inferred and should be confirmed against the source file.

### 3.3 Geography staging: `stg_ssd_*` (5 models)

`stg_ssd_admin1`, `admin2`, `admin3`, `adminlines`, `adminpoints` are handwritten: text trimmed with blanks to `NULL`, explicit casts (`valid_on::date`, `area_sqkm::numeric`, coordinates), geometry kept exactly as loaded (not repaired, not reprojected). They exist because common staging excludes geometry. Marts do not read them; they carry the geometry-aware tests ([section 7](#7-data-quality-and-testing)).

### 3.4 Audit model: `stage_common_audit`

A table built by calling the same planning macros for every `stg_common_*` model found in the dbt graph. It has one row per raw column per decision source (`common`; plus `jiaf` for the two JIAF tables), with status `STAGED` or `EXCLUDED` and the reason. It answers "why is this column not in staging" without opening the SQL.

### 3.5 YAML documentation

Every handwritten staging model has a YAML file with a description, column tests and, for JIAF and `name`, `meta.source_column` recording the raw column. `stg_common.yml` holds one description per common model plus the audit model's tests.

## 4. Intermediate Layer

Two models, both views, one per JIAF year: `int_jiaf_2025` and `int_jiaf_2026`. Each reads its handwritten staging model (`ref('stg_jiaf_south_sudan_<year>')`) and does only what is needed for the two years to be consumed together:

- `adm2_pcode` is upper-cased, matching `dim_locations`.
- `population_group` is standardized by the `standardize_population_group` macro (target values `idp`, `host_community`, `returnee`, `refugee`, `residents`).
- The eight sector PiN columns (`pin_cccm`, `pin_education`, `pin_nutrition`, `pin_food_security`, `pin_health`, `pin_overarching_protection`, `pin_shelter`, `pin_wash`) and `final_pin` are carried through.
- The years differ on purpose: 2025 has `affected_population`; 2026 has `affected_population_projection` and `severity`. Per the YAML, the 2026 population is a projection and severity exists only for 2026, so neither is comparable to the other year. No values are imputed.

Downstream, the intermediate models feed `dim_population`, `dim_severity` and the three JIAF facts. Their YAML declares all columns `not_null` and the ADM2 and population-group checks with `severity: warn`, so data gaps surface without stopping a build.

## 5. Marts Layer

The marts are tables in `cleaned_data` and are the interface for Power BI. Both folders were inspected model by model; the keys and grains below are what the SQL and YAML implement.

### 5.1 Dimension models

| Model | Content | Built from | Key |
|---|---|---|---|
| `dim_funding` | Three funding types: `fts_incoming_funding`, `fts_internal_funding`, `fts_outgoing_funding` | Hard-coded `VALUES` list | `funding_type_id`, sequential from 1 by alphabetical name; unique, not null |
| `dim_locations` | One row per ADM2 area: names and codes for ADM2, ADM1, ADM0, `area_sqkm`, `center_lat`, `center_lon`, plus `x_coord` / `y_coord` from the ADM2-level point | `stg_common_ssd_admin2`, left join to `stg_common_ssd_adminpoints` where `admin_level = 2`; codes upper-cased | `adm2_pcode`; unique, not null |
| `dim_population` | Distinct population groups of both JIAF years, blanks excluded | `int_jiaf_2025` union `int_jiaf_2026` | `population_id`, sequential by alphabetical name; unique, not null |
| `dim_sectors` | The eight JIAF sectors; `sector_name` holds the `pin_*` column name | Hard-coded `VALUES` list | `sector_id`, sequential by alphabetical name; unique, not null |
| `dim_severity` | Distinct `severity` values of 2026, blanks excluded | `int_jiaf_2026` | `severity_id`, sequential by alphabetical value; unique, not null |

IDs are generated with `row_number()` ordered by name (`collate "C"`), so they are stable only while the set of values is unchanged. No geometry is exposed by any dimension: common staging excludes it. No fact currently uses `dim_severity`.

### 5.2 Fact models

| Model | Grain | Built from | Measures and attributes |
|---|---|---|---|
| `fact_funding` | One row per source funding record per funding type (unique test on `funding_type_id`, `source_record_id`) | `stg_common_fts_incoming_funding`, `..._outgoing_...`, `..._internal_...` with `union all`, joined to `dim_funding`; HXL tag rows (`id` starting with `#`) removed | `amount_usd`; `original_amount`, `original_currency`, `exchange_rate` (incoming only); dates, flow and status attributes, source and destination organization and location text |
| `fact_funding_requirements` | One row per `country_code`, `requirement_name`, `requirement_year` (unique test) | `source('humanitarian_db', 'fts_requirements_funding')` directly; HXL tag rows removed | `funding_required_usd`, `funding_received_usd`, `plan_id` |
| `fact_jiaf` | Intended: one row per `year`, `adm2_pcode`, `population_group` (not enforced by a test) | `int_jiaf_2025` union all `int_jiaf_2026` | Wide: eight sector PiN columns and `final_pin` |
| `fact_jiaf_sector` | One row per `year`, `adm2_pcode`, `sector_id`, `population_id` (unique test) | The eight `pin_*` columns of both intermediate models, unpivoted, joined to `dim_sectors` and `dim_population` | `sector_pin_value`; `NULL` values are kept |
| `fact_jiaf_population` | Intended: one row per `year`, `adm2_pcode`, `population_group` (not enforced by a test) | `int_jiaf_2025` union all `int_jiaf_2026` | `affected_population` (2025 rows) and `affected_population_projection` (2026 rows); the other year's column is `NULL` |
| `fact_ssd_population_2025_2026` | One row per `admin2_pcode` and `year` by construction | `stg_common_south_sudan_county_population_2025_2026` | `population`; when several rows share a county and year, the row with the highest population is kept |

### 5.3 How the facts connect to the dimensions

Only these links are implemented and tested; the project does not declare a formal star schema.

| Fact | Link | Tested |
|---|---|---|
| `fact_funding` | `funding_type_id` to `dim_funding` | `relationships`, error |
| `fact_jiaf_sector` | `sector_id` to `dim_sectors`; `population_id` to `dim_population` | `relationships`, error |
| `fact_jiaf_sector` | `adm2_pcode` to `dim_locations` | `relationships`, warn |
| `fact_jiaf`, `fact_jiaf_population` | `adm2_pcode` and the text `population_group`; no surrogate IDs | No relationship tests in the marts (the intermediate models test `adm2_pcode` against `dim_locations`, warn) |
| `fact_ssd_population_2025_2026` | `admin2_pcode` (spelled differently from `adm2_pcode`) | None |
| `fact_funding_requirements` | `country_code` only; no dimension | None |

The dimension side of each tested link is unique. The fact side is not constrained, and cardinality beyond that is not asserted by the project.

Two modeling choices to be aware of:

- **Amounts are not additive across funding types.** `fact_funding` unions three sources that can describe overlapping money, and statuses (pledge, commitment, paid) are not equivalent. Its YAML says to filter by `funding_type_id` and `status` before summing `amount_usd`. `fact_funding_requirements` is deliberately not joined to `fact_funding`.
- **`fact_funding_requirements` bypasses staging.** Its SQL states that common staging does not expose the `requirements` and `id` columns, so it casts from the raw table itself.

## 6. Macros and Reusable Transformation Logic

Macros are organized in `macros/` by theme. Models call them while compiling; they hold the logic that would otherwise be repeated per dataset.

| Folder | Macros | Role |
|---|---|---|
| `common/` | `stage_common`, `stage_common_plan`, `common_column_name`, `audit_literal` | The profile-driven staging engine. `stage_common_plan` makes every column decision; `stage_common` renders the select and routes JIAF tables to the JIAF plan. `common_column_name` is the shared output-name rule; `audit_literal` formats values for the audit model. |
| `jiaf/` | `jiaf_tables`, `stage_common_jiaf_plan`, `jiaf_source_mapping`, `standardize_population_group` | JIAF structure check, header-row removal, per-year header-to-standard-name mapping, population group labels |
| `election/` | `election_tables`, `stage_election_plan` | Row filter built from profiling issues for the election and survey tables, then passed to `stage_common_plan` |
| `funding/` | `stage_funding` | `select *` from a source, keeping only rows where every column is non-null |
| `geography/` | `stage_geography` | Same logic as `stage_funding` |
| `macros/` root | `safe_numeric`, `generate_schema_name`, `standardize_population_group` | Numeric parsing, schema naming, population group labels |

How they interact with models:

- **One engine, several contexts.** JIAF and election staging do not reimplement staging. They compute a context (`filter`, `rename`, `meta`) and hand it to the single `stage_common_plan`, so blocking, conversion and naming rules stay identical everywhere.
- **`safe_numeric(col)`** returns the trimmed value cast to `numeric` only if it matches the numeric pattern, otherwise `NULL`. The same pattern is used by data profiling. It never raises, which is why `assert_jiaf_numeric_validity` exists.
- **`standardize_population_group(col)`** maps raw labels to the five standard values and is used by both intermediate models. The macro is defined twice (see [section 11](#11-known-inconsistencies-and-open-items)).
- **`generate_schema_name`** is what places staging, intermediate and mart models in `staging`, `intermediate` and `cleaned_data` instead of prefixed names.
- **Implemented versus defined.** Across the models inspected, only `stage_common` (through the 17 `stg_common_*` models), `safe_numeric`, `standardize_population_group`, `jiaf_*` and `generate_schema_name` are invoked. The election, funding and geography macros are defined but not called by any model reviewed, and `stage_common` does not route election tables to `stage_election_plan`.

## 7. Data Quality and Testing

Tests are declared in YAML (generic) and in `tests/` (singular SQL that returns offending rows). Severity is `error` unless stated. `dbt_utils` provides `unique_combination_of_columns` and `expression_is_true`.

### 7.1 Generic tests

| Layer | What is tested |
|---|---|
| Sources (`sources.yml`) | Nothing declared: no source tests and no freshness checks |
| `stg_common_*` | Nothing: descriptions only |
| `stage_common_audit` | Not null on key fields; `status` in (`STAGED`, `EXCLUDED`); `decision_source` in (`common`, `jiaf`); unique (`table_name`, `column_name`, `decision_source`) |
| `stg_jiaf_*` | Not null on `adm1_pcode`, `adm2_pcode`, `population_group`, `final_pin`; `adm2_pcode` exists in `stg_ssd_admin2` (warn) |
| `stg_ssd_*` | Not null names, codes and levels; unique pcodes; hierarchy links ADM2 to ADM1 (excluding `SS00`) and ADM3 to ADM2; unique ADM2 point per `adm2_pcode` where `admin_level = 2` |
| `int_jiaf_*` | All columns not null (warn); `adm2_pcode` exists in `dim_locations` (warn); `population_group` in the five standard values (warn) |
| Dimensions | Unique and not null on keys and names; `dim_locations` also not null on every attribute, including `x_coord` and `y_coord` |
| Facts | See [section 5.3](#53-how-the-facts-connect-to-the-dimensions); grain uniqueness on `fact_funding`, `fact_funding_requirements`, `fact_jiaf_sector`; `year` in (2025, 2026) on the JIAF facts |

### 7.2 Singular tests

| Test | Checks | Severity |
|---|---|---|
| `assert_common_staging_row_parity` | Raw row count equals staged row count for 11 common models (JIAF raw counts minus the one header row) | error |
| `assert_staging_coordinates_in_range` | Latitude and longitude of `stg_ssd_admin1/2/3` and `stg_ssd_adminpoints` within valid ranges | error |
| `assert_staging_geometry_type_srid` | Expected geometry type (polygon, line, point) and SRID 4326 in the five `stg_ssd_*` models | error |
| `assert_staging_geometry_validity` | Null, empty or invalid geometries | warn |
| `assert_jiaf_numeric_validity` | Raw JIAF values that are non-blank but fail numeric parsing (silently `NULL` otherwise), and negative values in the intermediate models | error |
| `assert_population_groups_match_across_years` | Both intermediate models use the same set of population groups | error |

### 7.3 What this does and does not cover

Tests check structure, keys, parsing, geometry and a few cross-model consistency rules. They do not validate business values (for example that a PiN figure is plausible), and the common staging models, the county population fact, the funding measures and the grain of `fact_jiaf` and `fact_jiaf_population` have no dedicated tests. Several checks are `warn` by design, so a passing run is not proof that the data is complete.

## 8. Analyses and Supporting Configuration

| Item | Role |
|---|---|
| `analyses/` | dbt's directory for SQL that is compiled with `ref()` and macros but never materialized (`analysis-paths` in `dbt_project.yml`). It is not part of the model graph, so nothing in this document depends on it. |
| `models/sources.yml` | Declares the two sources: `humanitarian_db` (schema `raw_data`, 17 tables) and `profiling` (schema `data_profiling`: `column_profile`, `profile_issue`, `profile_run`, `spatial_profile`). Staging macros and models reference them through `source()`. |
| `dbt_project.yml` | Project and profile name `south_sudan_humanitarian_intelligence_platform`; standard model, test, analysis, macro, seed and snapshot paths; default view materialization with the per-folder schema and materialization settings in [section 2](#schemas-and-materialization). No variables, hooks or seeds are configured. |
| `profiles.yml` | Target `dev`: PostgreSQL on `localhost:5432`, database `humanitarian_db`, user `postgres`, password from the `DB_PASSWORD` environment variable, default schema `staging`, 4 threads. |
| `create_dbt_profile.py` | Writes an equivalent profile to `~/.dbt/profiles.yml` from the repository's `.env` (`DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, `DB_PASSWORD`). dbt prefers the `profiles.yml` in the working directory, so the file in `transformation/` wins when run from there. |
| `packages.yml`, `package-lock.yml` | `dbt_utils` `>=1.1.0,<2.0.0`, locked at 1.4.1. |

## 9. Transformation Workflow

**Prerequisites.** The `i_p_f_w` pipeline has loaded the raw tables and completed a profiling run for each of them; `DB_PASSWORD` is set in the environment (dbt does not read `.env` itself). Compilation of the common staging models queries `raw_data` and `data_profiling`, so it needs a live database and fails with "no completed profiling run" for an unprofiled table.

| Step | What happens | dbt mechanism |
|---|---|---|
| 1 | Raw tables exist in `raw_data`; profiling results exist in `data_profiling` | Produced by `i_p_f_w` |
| 2 | Tables are declared | `sources.yml` |
| 3 | Staging views are built | `stg_*` models |
| 4 | Intermediate views are built | `int_jiaf_*` models |
| 5 | Marts are materialized as tables | `dim_*` and `fact_*` models |
| 6 | Tests run | Generic tests in YAML, singular tests in `tests/` |
| 7 | Power BI reads the marts | Outside dbt |

```
cd transformation
dbt deps            # install dbt_utils
dbt run             # build models
dbt test            # run all tests
dbt build           # models and their tests together
dbt docs generate   # catalog and lineage; view with: dbt docs serve
```

**Dependencies versus execution.** Steps 3 to 5 describe the layers, not a command order. dbt builds models in dependency order derived from `ref()` and `source()`, regardless of folder, and runs independent models in parallel (up to the 4 configured threads). `dbt run` then `dbt test` runs all tests after all models; `dbt build` runs each test as soon as the models it needs are built. The singular tests that join several models run once all of them exist.

**Lineage caveat.** At parse time the common staging macros return a placeholder instead of calling `source()`, so the generated lineage may not show `raw_data` or `data_profiling` as parents of the `stg_common_*` models, and the profiling dependency is not a dbt dependency at all. Check the lineage graph in `dbt docs` before relying on it for those models.

## 10. Power BI Integration

The marts in schema `cleaned_data` are persisted tables, so Power BI reads them like any PostgreSQL tables, without depending on views or macros. The repository contains the report file `humanitarian_overwatch.pbix`; its data model, relationships, refresh mode and measures were not inspected and are not documented here.

What the transformation layer provides to the report:

- **Funding.** `fact_funding` (records by funding type, joined to `dim_funding`) and `fact_funding_requirements` (requirements against funding received by country, plan and year).
- **Humanitarian need.** `fact_jiaf` (wide sector view), `fact_jiaf_sector` (one row per sector, convenient for slicing by `dim_sectors`) and `fact_jiaf_population` (affected population or projection) for 2025 and 2026, with consistent population group labels and upper-cased ADM2 codes.
- **Location.** `dim_locations` offers ADM2 names, hierarchy, area and centre or point coordinates. Boundary geometry is not exposed by the marts.
- **Population.** `fact_ssd_population_2025_2026` gives county population per year, deduplicated to one row per county and year.

Standardization in dbt (typed columns, one code format, one label set, removed header and HXL rows) means the report does not repeat cleaning logic. The additivity rules in [section 5.3](#53-how-the-facts-connect-to-the-dimensions) still apply to any measure built on `fact_funding`.

## 11. Known Inconsistencies and Open Items

Found while documenting; none are described above as working behaviour.

- **Duplicate macro.** `standardize_population_group` is defined in both `macros/standardize_population_group.sql` and `macros/jiaf/standardize_population_group.sql`, with different label mappings. dbt normally rejects two macros of the same name in one project, so one file is probably stale.
- **Orphaned YAML.** `fact_ssd_population_2025_2026.yml` declares a model named `dim_county_population`, which does not exist. Its description and tests (not null, `population >= 0`, year in 2025 and 2026) therefore do not apply to `fact_ssd_population_2025_2026`.
- **Missing YAML.** `stg_common_south_sudan_county_population_2025_2026` has no entry in `stg_common.yml`.
- **YAML versus SQL.** `dim_locations.yml` says the model includes geometry; the SQL selects none. It also names `stg_dcommon_ssd_adminpoints`, which does not exist.
- **Unused macros.** The election, funding and geography macros are not called by any reviewed model. The audit model's accepted `decision_source` values do not include `election`.
- **Unused dimension.** `dim_severity` is not referenced by any fact, and `severity` is not carried into `fact_jiaf`.
- **Unconfirmed mapping.** The 2026 handwritten JIAF mapping is marked in its YAML as inferred from raw positions.
- **Stale sibling document.** `common_staging.md` section 6 on name collisions does not match the macro (section 3.1).
- **Mixed YAML syntax.** Test declarations mix `tests:` and `data_tests:` keys, and `arguments:` blocks appear in only some files.

## Related Documentation

- [i_p_f_w framework documentation](../i_p_f_w.md): the ingestion, metadata and profiling framework that produces the `raw_data` and `data_profiling` schemas used here
- [Common staging](common_staging.md): decision rules of `stage_common` and `stage_common_plan`
- dbt generated documentation: `dbt docs generate` followed by `dbt docs serve` publishes the model catalog, column descriptions, test list and lineage graph for this project
