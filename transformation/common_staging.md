# Common Staging

## 1. Purpose

Common staging creates a standardized staging view for a raw source
table using the results of its latest completed data-profiling run.

The staging logic is profile-driven: it evaluates each raw column,
decides whether the column can be staged safely, applies only the
permitted standardization or conversion, and records the decision for
auditing.

The process is designed for heterogeneous humanitarian datasets. It does
not impose a fixed set of business columns or require every source table
to have the same structure.

## 2. Entry point and execution flow

The public macro is:

``` jinja
{{ stage_common(table_name) }}
```

Its behavior is:

1.  Resolve the raw table from the configured dbt source.
2.  Check whether the table belongs to the configured JIAF table list.
3.  If it is a JIAF table, delegate to `stage_common_jiaf`.
4.  Otherwise, call `stage_common_plan` to build the common staging
    plan.
5.  Fail compilation if no columns are eligible for staging.
6.  Generate a `SELECT` containing the staged columns and two lineage
    fields.

The common path described in this document applies to non-JIAF tables.
The shared planning macro also accepts a JIAF configuration, but the
public `stage_common` macro routes JIAF tables to the separate JIAF
staging implementation.

During dbt's parse phase, when `execute` is false, the macro returns a
placeholder query rather than querying the profiling tables.

## 3. Profiling run used

For each source table, the planner selects the latest completed
profiling run.

The lookup:

-   Matches `column_profile.table_name` to the requested raw table.
-   Joins `column_profile` to `profile_run`.
-   Considers only runs whose status is `completed`.
-   Orders by profiling start time, then run ID, in descending order.
-   Selects the most recent run.

If no completed profiling result is found, compilation fails. The macro
does not silently stage the table without profiling information.

The selected run ID is retained in the output as `_profile_run_id` and
in every column-level audit record.

## 4. How profiling issues affect staging

The planner evaluates open or reviewed issues from the selected
profiling run. Only issues with an associated column profile are
considered.

For the common, non-JIAF path, an issue blocks a column when either:

-   Its severity is `error` or `critical`; or
-   Its issue type is not one of the explicitly tolerated types:
    -   `constant_column`
    -   `missing_values`
    -   `type_mismatch`
    -   `mixed_type_values`
    -   `excessive_missingness`

The issue must also have affected rows greater than zero. For the common
path, a null `affected_rows` value is treated as one, so it is not
ignored.

Consequently, the five listed issue types are not automatically treated
as proof that a column is safe. They are tolerated by the issue-type
filter only when their severity is not `error` or `critical`. Other
issue types block staging when they affect rows.

A column identified as having mixed-type values is also excluded on the
common path when the raw column is a string, even if the issue did not
otherwise set the blocked flag.

When a column is blocked, the planner records the profiling issue types
and severities in the exclusion reason.

## 5. Column-by-column staging decisions

The planner inspects the raw table's columns and compares them with the
latest profiling results. Each column is assigned an output alias and
then classified.

The following checks are applied in order.

### 5.1 Spatial columns

A column is excluded when either:

-   The profiling results identify it in `spatial_profile`; or
-   Its database type is `user-defined`, `geometry`, or `geography`.

These columns are not included in common staging. The exclusion reason
identifies them as columns handled by geospatial staging.

### 5.2 Columns missing from the profiling run

A raw column that has no matching entry in the latest `column_profile`
results is excluded.

This prevents the planner from making a staging decision without
profiling evidence for that column.

### 5.3 Columns with blocking profiling issues

Columns marked as blocked by the issue rules are excluded. On the common
path, string columns with a `mixed_type_values` issue are also excluded.

### 5.4 String columns

String columns are evaluated using the profiler's `inferred_type` and
`distinct_count`.

Before a string value is retained or converted, the common staging
expression:

-   Collapses each run of whitespace characters to a single space.
-   Trims leading and trailing whitespace.
-   Converts an empty result to SQL `NULL`.

This cleanup is expressed as:

``` sql
nullif(
    btrim(regexp_replace(column_name, '[[:space:]]+', ' ', 'g')),
    ''
)
```

The planner then chooses between retaining the cleaned value as text and
attempting a type conversion.

#### Numeric-looking strings retained as text

A string column inferred as numeric is retained as cleaned text when
either condition applies:

-   Its normalized output name matches an identifier-like pattern
    containing tokens such as `pcode`, `code`, `id`, `uuid`, `phone`,
    `mobile`, `zip`, `postal`, or `iso` (including numbered ISO tokens);
    or
-   Its profiled distinct-value count is at most 10.

This protects identifier and code values from being treated as
quantitative measures. It also keeps low-cardinality numeric-looking
fields as text, which is appropriate for many codes, categories, and
enumerations.

#### Numeric conversion candidates

A string column inferred as numeric is considered for conversion to
`numeric` only when it is not classified as identifier-like and has more
than 10 distinct values.

The conversion is not performed immediately. The planner first verifies
every non-empty value in the raw column.

The accepted numeric format is:

``` text
^[-+]?([0-9]+[.]?[0-9]*|[.][0-9]+)$
```

If any non-empty value fails this pattern, the entire column is excluded
rather than partially converted.

If all non-empty values conform, the planner checks for leading-zero
values matching:

``` text
^[-+]?0[0-9]
```

When any such value exists, the column remains cleaned text to preserve
its leading zeros. Otherwise, the cleaned value is cast to `numeric`.

A candidate with no non-empty values is also excluded from conversion.

#### Datetime conversion candidates

A string column inferred as `datetime` is checked against the accepted
ISO-style date/time pattern. The supported forms begin with a year from
1900 through 2099 and use `YYYY-MM-DD`, optionally followed by a time
component.

The pattern permits: - A date only; or - A date followed by a space or
`T`, an hour and minute, and optionally seconds and fractional seconds.

The planner also performs calendar validation. It checks that the day
number does not exceed the number of days in the relevant month,
including leap-year behavior. This avoids attempting a date cast on
impossible calendar dates.

If any non-empty value fails the format check, if any date fails the
calendar check, or if the column has no non-empty values, the entire
column is excluded.

If all values are valid: - Date-only values are cast to `date`. - Values
containing a time component are cast to `timestamp`.

The conversion is all-or-nothing; the planner does not cast valid rows
while silently replacing invalid rows with nulls.

### 5.5 Other string columns

String columns that are not selected for numeric or datetime conversion
are staged as cleaned text using the whitespace normalization described
above.

### 5.6 Non-string, non-spatial columns

Non-string columns that have passed the profiling and spatial checks are
selected using their quoted raw column name. The common staging logic
does not apply an additional cast or value normalization to these
columns.

## 6. Output column naming

Every staged raw column receives a normalized output name through
`common_column_name`.

The naming rules are:

1.  Convert the name to lowercase.
2.  Replace each consecutive run of non-alphanumeric characters with one
    underscore.
3.  Remove leading and trailing underscores.
4.  Prefix the result with `c_` if the normalized name is empty or
    begins with a digit.

Examples:

  Raw column name          Staging column name
  ------------------------ ---------------------
  `Admin 2 P-Code`         `admin_2_p_code`
  `Total Population (%)`   `total_population`
  `2026 value`             `c_2026_value`
  `!!!`                    `c_`

For JIAF planning, configured rename mappings take precedence over the
common naming function.

After all columns have been classified, the planner checks for duplicate
output aliases. If two raw columns resolve to the same output name,
compilation fails with an output-name-collision error. It does not
silently rename one of the columns.

## 7. Verification scan and conversion safety

The planner builds one aggregate verification query for all string
columns that are candidates for numeric or datetime conversion.

For numeric candidates, it counts: - Non-empty values; - Values that
fail the numeric format; - Values with leading zeros.

For datetime candidates, it counts: - Non-empty values; - Values that
fail the accepted date/time format; - Values containing a time
component; - Values with an invalid calendar day.

The checks are performed against the raw table before the final `SELECT`
is generated. For the common path, the verification query scans the
table without an additional row filter.

This scan is a safety gate for conversion candidates. It does not modify
the raw data.

## 8. Final staging model output

The planner returns: - `run_id`: the profiling run used; - `selects`:
SQL expressions for eligible staged columns; - `excluded`: raw column
names and their exclusion reasons; - `audit_records`: one decision
record for every raw column.

The common staging model selects all eligible columns and appends two
lineage fields:

  -----------------------------------------------------------------------
  Output field                        Meaning
  ----------------------------------- -----------------------------------
  `_source_table`                     Name of the raw source table from
                                      which the row originated

  `_profile_run_id`                   ID of the completed profiling run
                                      used to make the staging decisions
  -----------------------------------------------------------------------

The common staging query does not add a `WHERE` clause. It therefore
does not intentionally filter source rows. Its transformations are
column-level: values may be whitespace-normalized, converted to
`numeric`, converted to `date` or `timestamp`, or excluded at the column
level.

If no columns are eligible for common staging, compilation fails instead
of creating a model containing only lineage fields.

## 9. Column-level audit decisions

For every raw column, the planner creates an audit record containing:

  -----------------------------------------------------------------------
  Audit field                         Meaning
  ----------------------------------- -----------------------------------
  `table_name`                        Raw source table name

  `column_name`                       Original raw column name

  `staging_column`                    Normalized or configured output
                                      name; null when excluded

  `status`                            `STAGED` or `EXCLUDED`

  `reason`                            Exclusion reason; null for staged
                                      columns

  `profile_run_id`                    Profiling run used for the decision

  `decision_source`                   `common` for the common path;
                                      `jiaf` when the shared planner is
                                      invoked with JIAF configuration
  -----------------------------------------------------------------------

For staged columns, the record contains the output column name, status
`STAGED`, and no exclusion reason.

For excluded columns, the record contains status `EXCLUDED`, a null
staging column, and the reason the column was not selected.

The shared `stage_common_plan` macro returns these records for use by
the audit model. The `stage_common` macro itself uses the plan to
generate the staging `SELECT` and logs the number of staged and excluded
columns, including the exclusion reasons.

## 10. What common staging does and does not do

**It does:** - Use the latest completed profiling run to guide column
selection. - Exclude spatial columns from the common path. - Exclude
columns without profiling results. - Exclude columns with blocking
profiling issues. - Normalize output column names and detect name
collisions. - Clean whitespace in staged string values. - Convert string
columns to numeric or date/time types only after whole-column
validation. - Preserve identifier-like and low-cardinality
numeric-looking strings as text. - Attach source-table and profiling-run
lineage. - Produce column-level staging decisions for auditing.

**It does not:** - Define business-specific dimensions, facts, or
analytical measures. - Standardize domain-specific categories or code
systems. - Resolve missing values or impute data. - Deduplicate
records. - Filter source rows in the common staging `SELECT`. - Perform
geospatial transformations; spatial columns are excluded for separate
handling. - Guarantee that a column is semantically correct merely
because its values pass a format check. - Partially convert a column
when only some values are valid.

Common staging is therefore a structural and type-safety staging step,
not a substitute for dataset-specific business transformations or
analytical modeling.
