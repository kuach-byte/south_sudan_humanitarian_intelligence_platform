# Orchestration

Runs the framework end to end: bootstrap the database, prevalidate and register the landing files, load them into `raw_data`, profile them. Two layers:

| File | Role |
|---|---|
| `i_p_f_w/orchestration/pipeline_runner/pipeline_runner.py` | `PipelineRunner`: one method per stage. Calls the stage modules, logs, and turns failures into `RuntimeError`. No Dagster dependency. |
| `i_p_f_w/orchestration/dagster/assets.py` | Five Dagster assets, each a one-line wrapper around a `PipelineRunner` method. |
| `i_p_f_w/orchestration/dagster/definitions.py` | `Definitions` object that registers the five assets. This is the code location Dagster loads. |

All business logic lives in the stage modules (`schemas`, `ingestion`, `metadata_manager`, `data_profiling`). The orchestration layer only sequences them and decides what counts as a failure.

## Asset graph

```
database_bootstrap                      (no dependencies, nothing depends on it)

prevalidation ──► metadata_registration ──► loading ──► data_profiling
      │                                       ▲
      └───────────────────────────────────────┘   (loading also takes prevalidation's output)
```

| Asset | Upstream | Dependency type | Returns | `PipelineRunner` method |
|---|---|---|---|---|
| `database_bootstrap` | none | | `None` | `run_database_bootstrap()` |
| `prevalidation` | none | | `list[dict]` | `run_prevalidation()` |
| `metadata_registration` | `prevalidation` | data (function argument) | `None` | `run_metadata_registration(results)` |
| `loading` | `prevalidation`, `metadata_registration` | data from `prevalidation`; ordering-only `deps=` on `metadata_registration` | `None` | `run_loading(results)` |
| `data_profiling` | `loading` | ordering-only `deps=` | `dict` | `run_data_profiling()` |

`prevalidation` is the only asset whose output is consumed as data. Everything else passes information through the database and the `data/` folders.

![Dagster asset catalog after a full materialization](../../resources/dagster_screenshot.png)

The screenshot shows the Dagster catalog under code location `i_p_f_w.orchestration.dagster.definitions`, group `default`, with all five assets materialized on Dec 20 between 4:24 PM and 4:27 PM. `database_bootstrap` and `prevalidation` share the 4:24 timestamp, which matches the graph above: neither waits for the other.

## Running

```
dagster dev -m i_p_f_w.orchestration.dagster.definitions     # UI; select assets and Materialize
```

```python
PipelineRunner().run()    # same four stages in order, without Dagster
```

The module path is the code location name shown in the screenshot. `PipelineRunner.run()` runs prevalidation → registration → loading → profiling and returns the profiling summary. **It does not call the bootstrap**, so the database must already exist.

## `PipelineRunner`

`PipelineRunner(project_root=None)` sets `self.root` to the project root, resolved as `Path(__file__).resolve().parents[3]` unless a root is passed. Every asset creates its own instance; the class holds no other state.

| Method | Calls | Returns | Fails (raises `RuntimeError`) when |
|---|---|---|---|
| `run_database_bootstrap()` | `run_bootstrap()` | bootstrap summary | Any exception from the bootstrap |
| `run_prevalidation()` | `Prevalidationjob(root).run()` | list of result dicts, one per file | Prevalidation itself raises. Rejected and skipped datasets do **not** fail the stage; they are only counted in the log |
| `run_metadata_registration(results)` | `YamlMetadataParser.enrich()`, then `MetadataRegistry().run()` | `None` | Any sidecar YAML is invalid (nothing is registered), the registry raises, or the registry returns a non-zero exit code |
| `run_loading(results)` | `Loader(root).run(metadata, data)` per valid dataset | number of valid datasets | At least one dataset failed to load. Raised **after** all valid datasets were attempted |
| `run_data_profiling()` | `run_profiling()` | summary `{"completed", "failed", "missing_tables"}` | `run_profiling` raises, or `summary["failed"]` is non-empty. `missing_tables` only logs a warning |

### Stage behaviour in detail

**Prevalidation.** Returns every file's result, with statuses `valid`, `rejected` or `skipped` (already in `achieved/`). Side effect: rejected files move to `data/rejected/` during this stage. The result for a valid file carries the loaded DataFrame (`data`) and its `metadata`.

**Metadata registration.** Only `valid` results are used. Sidecar fields are merged into the metadata dicts first; any YAML error aborts before the database is touched. The registry then commits one transaction per dataset, so a database failure on one dataset does not roll back the others, and the stage still raises at the end.

**Loading.** Datasets are loaded one by one; a failure is logged and the loop continues. Datasets that loaded are committed and their files moved to `achieved/`; failed ones stay in `landing/`. The stage then raises, so `data_profiling` is not run even though some datasets loaded.

**Data profiling.** `run_profiling()` is called without arguments, so it profiles **every registered dataset with a table in `raw_data`**, not only the ones loaded in this run. Each execution adds a new `profile_run` per dataset.

### Return values and what Dagster keeps

`run_database_bootstrap()` returns a summary and `run_loading()` returns a count, but the corresponding assets are typed `-> None` and discard them. Only `prevalidation` (list of dicts) and `data_profiling` (summary dict) store an output.

## Behaviours worth knowing

- **`database_bootstrap` is not wired into the graph.** No asset declares it as a dependency, so when all five are selected, Dagster is free to run it in parallel with `prevalidation` and before or after `metadata_registration`. On an empty database, `metadata_registration` needs the `metadata_manager` tables that the bootstrap creates, so a first full run can fail depending on timing. Adding `deps=[database_bootstrap]` to `metadata_registration` would fix the ordering; the current code does not do this.
- **`prevalidation` output is persisted by Dagster.** No resources or IO manager are configured in `Definitions`, so the default IO manager serializes the returned `list[dict]`, including every valid DataFrame, and reloads it for `metadata_registration` and `loading`. Large datasets are therefore held in memory and written to Dagster storage on top of the load itself.
- **Re-materializing a downstream asset alone reuses the stored `prevalidation` output.** After a successful load the data file and YAML have been moved to `achieved/`, so `loading` on its own fails the source-hash check (the file is no longer at `source.path`). To re-ingest, materialize from `prevalidation` onward; a file already in `achieved/` is skipped there.
- **A failed `loading` blocks `data_profiling`.** Dagster skips downstream assets of a failed asset, so one bad dataset prevents profiling of the ones that loaded. They are profiled on the next successful run, because profiling covers all registered datasets.
- **Rejected datasets never fail the pipeline.** A run with only rejected files succeeds with nothing to register or load. Check the `prevalidation` log counts to see them.
- **Only the stages are Dagster assets.** There are no schedules, sensors, partitions, asset checks, resources or run configuration in `definitions.py`.
- **Stale comment.** The comment in `PipelineRunner.__init__` describes the path `<root>/data_engineering_layer/orchestration/dagster/pipeline_runner/...`, which does not match the imports (`i_p_f_w.orchestration.pipeline_runner.pipeline_runner`). `parents[3]` resolves to the project root for the layout `<root>/i_p_f_w/orchestration/pipeline_runner/pipeline_runner.py`.
