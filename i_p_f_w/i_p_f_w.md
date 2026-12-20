# i_p_f_w: Information Processing Framework

`i_p_f_w` takes raw data files from a landing folder, loads them unchanged into PostgreSQL/PostGIS, records where each dataset came from and where it went, and profiles the loaded tables for quality. Every step is checked, repeatable and leaves a trace in the database or the file system.

This document is the entry point. It explains how the parts fit together; each component's own document holds the implementation details.

## Framework overview

Data teams that receive files from many providers (CSV, Excel, JSON, Parquet, GeoJSON, Shapefile, GeoPackage) need three things before any transformation work starts:

1. A **faithful copy** of each file in a database, with proof that nothing changed on the way in.
2. A **record of provenance**: provider, contributor, time period, original file, and target table.
3. A **quality assessment** of what actually arrived: missing values, placeholder values, inferred types, duplicates, invalid geometries.

`i_p_f_w` covers exactly this stage. It deliberately does **not** type, clean or deduplicate data. The `raw_data` layer is a faithful copy, and transformation belongs to downstream tooling (dbt staging) that reads from it.

## Core functionality and responsibilities

| Responsibility | How the framework delivers it |
|---|---|
| Safe intake | Files are read without type inference, validated, and hashed. Unreadable, empty or malformed files are moved to `rejected/` instead of being loaded. |
| Fidelity | Raw tables keep column names and values as written. Each load is verified by comparing a SHA-256 row digest of the rows sent with the rows stored, before commit. |
| Provenance | A registry holds one `dataset`, one `source` and one `target` row per dataset. Descriptive source fields come from a YAML sidecar next to each data file. |
| Quality profiling | Per-column counts, inferred types, metrics, distributions, correlations, spatial checks and a list of data-quality issues are stored per profiling run. |
| Repeatability | Bootstrap and registration are idempotent, loading is a full table replace, files already in `achieved/` are skipped, and profiling keeps every run as history. |
| Coordination | A single runner sequences the stages; Dagster exposes them as assets. |

Dataset identity throughout is the **file stem** (for example `jiaf_south_sudan_2025`), which is also the raw table name. Stems must be unique across `data/landing`.

## System architecture

The package is organised by responsibility:

```
i_p_f_w/
├── schemas/            database DDL and the bootstrap that applies it
├── ingestion/          prevalidation, loading, integrity checks
├── metadata_manager/   YAML sidecar parsing and dataset registry
├── data_profiling/     profiling of loaded tables
├── orchestration/      PipelineRunner and Dagster assets
└── data/
    ├── landing/        incoming files and YAML sidecars
    ├── rejected/       files that failed prevalidation
    └── achieved/       files that were loaded successfully
```

Everything persistent lives in one PostgreSQL database with PostGIS, split into three schemas:

| Schema | Content | Written by |
|---|---|---|
| `raw_data` | One table per dataset, as loaded | Loader |
| `metadata_manager` | Dataset registry: `dataset`, `source`, `target` | MetadataRegistry |
| `data_profiling` | Runs, column profiles, metrics, distributions, correlations, spatial profiles, issues | Profiling |

## Architecture diagram

```mermaid
flowchart LR
    subgraph INPUTS["External inputs"]
        F["Data files<br/>CSV, Excel, JSON, Parquet,<br/>GeoJSON, Shapefile, GeoPackage"]
        Y["YAML metadata sidecar<br/>one per data file"]
    end

    ORCH["Orchestration<br/>PipelineRunner + Dagster assets"]

    subgraph FW["i_p_f_w stages"]
        B["Database bootstrap<br/>Schemas"]
        P["Prevalidation<br/>Ingestion"]
        M["Metadata registration<br/>Metadata Manager"]
        L["Loading<br/>Ingestion"]
        D["Data profiling"]
    end

    subgraph DB["PostgreSQL / PostGIS"]
        SM["metadata_manager<br/>dataset, source, target"]
        SR["raw_data<br/>one table per dataset"]
        SP["data_profiling<br/>runs, profiles, metrics, issues"]
    end

    REJ["data/rejected/"]
    ACH["data/achieved/"]
    X["Downstream consumers<br/>outside i_p_f_w"]

    F --> P
    Y --> M
    P -->|"invalid files"| REJ
    P -->|"valid: data + metadata"| M
    P -->|"valid: data + metadata"| L
    M -->|"registered first"| L
    M --> SM
    L --> SR
    L -->|"after verified commit"| ACH
    SR --> D
    SM -->|"target lookup"| D
    D --> SP

    B -->|"creates schemas and tables"| DB

    ORCH -.-> B
    ORCH -.-> P
    ORCH -.-> M
    ORCH -.-> L
    ORCH -.-> D

    SR --> X
    SP --> X
```

**How to read it.** Solid arrows are data or files moving; dotted arrows are orchestration starting a stage. Follow the solid path from the left: files enter prevalidation, valid ones are registered in `metadata_manager` and loaded into `raw_data`, then profiling reads `raw_data` (using the registry to find each table) and writes `data_profiling`. Files leave `landing/` in only two directions: `rejected/` or `achieved/`. The database bootstrap sits outside that path because it only prepares the schemas the other stages write to.

## Data processing lifecycle

| Step | Stage | What happens | Outcome |
|---|---|---|---|
| 0 | Bootstrap | Creates the database if missing, then the three schemas and their tables. Safe to repeat. | Schemas ready |
| 1 | Prevalidation | Discovers files in `landing/` in chronological order of the date in their name, hashes each source file, reads it without altering values, validates it, and hashes it again. | Per file: `valid`, `rejected` (moved to `rejected/` with its YAML) or `skipped` (already in `achieved/`) |
| 2 | Metadata registration | For valid datasets, merges the YAML sidecar fields with the pipeline-derived fields (type, path, file type, target) and writes the registry rows, one transaction per dataset. | `dataset`, `source`, `target` rows |
| 3 | Loading | Re-checks the source hash, replaces the raw table inside one transaction, copies the rows in, reads them back and compares digests. A mismatch rolls the whole load back. After commit, the data file and its YAML move to `achieved/`. | Verified table in `raw_data` |
| 4 | Profiling | For every registered dataset whose table exists in `raw_data`, creates a new profiling run, scans the table, and stores profiles, metrics, distributions, correlations, spatial profiles and issues in one transaction. | New `profile_run` with results |

Points that follow from the implementation:

- **Traceability.** The path a dataset took is recoverable from three places: the registry (`source`, `target`), the file's final folder (`achieved/` or `rejected/`), and the profiling run history. Hashes tie the loaded rows back to the source file.
- **Failures are isolated per dataset.** A rejected file does not stop the others. A failed load leaves that file in `landing/`. Profiling failures are recorded on the run with an error message.
- **Failures are loud at stage level.** Loading and profiling raise after attempting every dataset if any failed, so a stage with failures does not look successful to the orchestrator.
- **Profiling covers all registered datasets**, not only the ones loaded in the current run.
- **Bootstrap ordering is not enforced by the Dagster graph.** `database_bootstrap` has no dependents, and `PipelineRunner.run()` does not call it. It must have run before the first pipeline execution. See the orchestration document for details.

## Component overview

| Component | Responsibility | Relationship to the others |
|---|---|---|
| **Schemas** | DDL for `raw_data`, `metadata_manager` and `data_profiling`, and the idempotent bootstrap that creates the database and applies it. | Creates what every other component writes to. Takes its connection settings from the Metadata Manager's configuration. |
| **Ingestion** | Prevalidation (discover, read, validate, hash, reject) and Loader (create raw table, copy, verify by digest, move to `achieved/`). | Produces the metadata dict that the Metadata Manager completes and persists. Reuses the Metadata Manager's sidecar helpers so YAML files travel with their data file. |
| **Metadata Manager** | Parses and validates the YAML sidecar and registers dataset, source and target rows. | Supplies the registry that Profiling uses to locate tables, and the database settings shared by Schemas and Profiling. |
| **Data Profiling** | PL/pgSQL functions plus Python orchestration that profile each raw table and persist results and issues. | Reads `raw_data` and `metadata_manager`; writes only `data_profiling`. Does not modify profiled tables. |
| **Orchestration** | `PipelineRunner` (one method per stage, failures raised as `RuntimeError`) and five Dagster assets that wrap it. | Imports every other component and fixes the stage order: prevalidation, registration, loading, profiling. |

## Component documentation

| Component | Read this for |
|---|---|
| [Schemas](i_p_f_w/schemas/schemas.md) | Table definitions, constraints and indexes of the three schemas, and how the bootstrap behaves |
| [Orchestration](i_p_f_w/orchestration/orchestration.md) | The Dagster asset graph, `PipelineRunner` stage behaviour, failure semantics and known ordering caveats |
| [Data Profiling](i_p_f_w/data_profiling/data_profiling.md) | What is computed per column and per run, type inference rules, issue types and severities, SQL functions |
| [Ingestion](i_p_f_w/ingestion/ingestion.md) | Fidelity rules per file format, prevalidation checks, loader steps, SHA-256 integrity checks and known limits |
| [Metadata Manager](i_p_f_w/metadata_manager/metadata_manager.md) | YAML sidecar format and validation, registry tables, registration behaviour |

## Conclusion

`i_p_f_w` is the controlled entry point between incoming files and anything built on top of them. It admits only files that pass prevalidation, keeps their content unchanged, proves the load by digest, records provenance in a registry, and profiles every loaded table so that quality problems are visible before transformation begins. Cleaning, typing and modelling are left to the downstream layers that consume `raw_data` and `data_profiling`.
