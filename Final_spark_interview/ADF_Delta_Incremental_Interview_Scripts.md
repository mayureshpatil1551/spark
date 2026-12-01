# ADF, Incremental Loading, Delta, SQL & Storage — Interview Scripts

**Prepared around your project experience:** FinOps Dataverse (ADF, Azure Databricks, PySpark, Delta Lake, ADLS Gen2; 16+ TB) and e-Clinical Data Platform (PySpark, Apache Iceberg, AWS S3; 20+ TB).

> Use first-person wording only for work you personally performed. Where a question asks about a feature you have not configured hands-on, present the answer as how you would design it.

## ADF activities and triggers

### 1. What does the Lookup activity do?

**Interview script:**

“Lookup activity reads a small amount of data or configuration from a source and makes the output available to subsequent pipeline activities.

For example, in a metadata-driven ingestion framework, I can use Lookup to read configuration rows containing source table name, target table name, load type and watermark column. I can then pass those values to a ForEach activity or a Databricks notebook.

Lookup can return a single row or multiple rows, depending on its settings. It is useful for reading control-table information, not for moving large volumes of data.”

For multiple rows, set **First row only = false** and use the returned array in subsequent activities.

### 2. How are Lookup and Get Metadata activities different?

**Interview script:**

“Lookup reads actual data or query results from a supported source. For example, I can read ingestion configuration records from a SQL control table.

Get Metadata reads metadata about a file, folder or dataset. For example, it can return file name, size, last modified time, structure or child items, depending on the connector and selected field list.

In short, Lookup is for reading data values; Get Metadata is for reading information about the data object.”

| Lookup | Get Metadata |
|---|---|
| Reads data or query results | Reads object, file or folder metadata |
| Returns rows and columns | Returns selected metadata fields |
| Example: read a control table | Example: list files in a folder |

### 3. If a pipeline fails in one window, will the next window still run?

**Interview script:**

“For a Tumbling Window Trigger, each window is tracked separately. A failure in one window does not automatically mean all later windows are cancelled. A later window can run according to the trigger configuration and its dependencies.

If I configure dependencies between windows or upstream and downstream triggers, those dependencies can affect whether a window is eligible to run. I would check the dependency settings and Monitor page rather than assume the behaviour.

For recovery, I identify the failed window, fix the root cause and rerun that specific window. I also make the pipeline idempotent so a retry does not duplicate data.”

**Remember:** Distinguish independent windows from configured dependencies. Do not promise that every later window always runs; dependency and concurrency settings matter.

### 4. Will backdated runs happen once we deploy the schedule?

**Interview script:**

“No. A normal Schedule Trigger does not automatically backfill every missed historical execution just because we publish or start it. It starts according to its configured schedule from its start time onward.

If the business needs historical dates, I explicitly design a backfill process—for example, pass a date range to the pipeline and use a ForEach to process each date—or use Tumbling Window Trigger backfill for window-based processing.

I validate the trigger start time, time zone and recurrence before enabling it.”

### 5. A pipeline must first run for the past 10 days, then as usual. Which trigger does this?

**Interview script:**

“I would separate the historical backfill from the regular schedule.

For the initial 10 days, I would create a backfill process that generates the required 10 date windows and invokes the same reusable pipeline for each date, passing the processing date or window start and end times as parameters. I would control concurrency and make each date’s load idempotent.

After the backfill is complete and validated, I would enable the regular Schedule Trigger for daily processing.

If the requirement is continuous, tracked time windows with built-in backfill and dependencies, I would consider a Tumbling Window Trigger. Simply deploying a Schedule Trigger does not automatically process the previous 10 days.”

### 6. Have you developed pipelines on your own? Which activities have you used?

**Interview script:**

“Yes. In my FinOps Dataverse project, I worked on ADF pipelines to orchestrate ingestion from sources such as Oracle and flat files into the Databricks processing layer.

The pipeline design involved activities such as Lookup for reading configuration, Copy Data for data movement where required, ForEach for iterating through configured sources or files, and Databricks Notebook activity for PySpark transformations. I also used pipeline parameters and expressions to make the flow reusable.

The data was processed in Databricks and stored in Delta tables on ADLS Gen2. I also considered validation, logging and failure handling as part of the pipeline flow.”

**Only mention activities you personally worked with.** If asked about another activity, explain its purpose and say whether you used it hands-on or understand it conceptually.

---

## Incremental loading

### 7. What is a watermark?

**Interview script:**

“A watermark is a value that helps the pipeline identify what data has already been processed, so the next run can process only new or changed data.

For example, suppose the last successful load processed records up to `2026-11-30 23:59:59`. The pipeline stores that value. In the next run, it reads records where the source timestamp is greater than the stored watermark.

After the target load and validation succeed, I update the watermark. If the load fails, I do not advance the watermark, because that could cause records to be skipped.”

**SQL example:**

```sql
SELECT *
FROM source_table
WHERE modified_timestamp > :last_successful_watermark;
```

A timestamp-only watermark can miss records that share the same timestamp or arrive late. In production, consider a composite watermark such as `(modified_timestamp, primary_key)`, a CDC sequence, or a source change-tracking version.

### 8. Is a watermark always a timestamp, or are there other ways?

**Interview script:**

“No. A watermark does not have to be a timestamp. It can be any reliable, increasing or ordered value that identifies the processing position.

Examples include a modified timestamp, increasing identity or sequence ID, database change-tracking version, CDC log sequence number, source batch ID, or a composite value such as timestamp plus primary key.

I select the watermark based on what the source system reliably provides. The important thing is that it supports correct restart and does not skip changes.”

---

## Performance, Delta and SQL

### 9. What performance issue did you fix in your last project, how did you find it, and how did you improve it?

**Interview script:**

“In my FinOps Dataverse project, we were working with more than 16 TB of financial data, and report query latency was an important performance concern.

I looked at the query patterns and storage layout, focusing on how data files were organized and how reporting queries accessed the tables. We applied techniques such as Z-Ordering, clustering and compaction so that the data layout better matched the query patterns.

As a result, report query latency improved by around 40% across more than 300 reports.

My general approach is to measure first, identify whether the bottleneck is scanning, shuffle, skew or small files, apply the relevant optimization, and then compare runtime and query metrics before and after.”

If asked how you diagnosed it, mention only the evidence you actually reviewed. For Spark jobs, useful evidence includes Spark UI stages, task duration, shuffle read/write, spill, file counts and the query plan.

### 10. A Delta table is slow because of many small files. Which command merges them into bigger files?

**Interview script:**

“For a Delta table, I use `OPTIMIZE` to compact small files into larger files. This reduces file-management overhead and can improve query performance.”

```sql
OPTIMIZE finance.transactions;
```

To optimize a particular partition, use a predicate where supported:

```sql
OPTIMIZE finance.transactions
WHERE transaction_date >= DATE '2026-11-01';
```

The appropriate file size depends on the workload and platform settings.

### 11. Is there one more command you're aware of?

**Interview script:**

“Yes. `REORG TABLE ... APPLY (PURGE)` is another command I am aware of, but it serves a different purpose. It rewrites files to physically apply soft deletes and deletion vectors. It is not the general-purpose small-file compaction command; `OPTIMIZE` is the usual command for compaction.”

```sql
REORG TABLE finance.transactions
APPLY (PURGE);
```

“After obsolete files are no longer needed and meet retention rules, `VACUUM` can remove eligible files.”

```sql
VACUUM finance.transactions;
```

If the interviewer means another compaction-related command, mention `OPTIMIZE ... ZORDER BY (column_name)` where supported. Z-Ordering improves data skipping for suitable filter columns; it is not a replacement for choosing a good partitioning and file layout.

### 12. Column 1 has duplicates (11, 22, 33, 44 across 8 records) with different timestamps in column 2. How do you keep only the latest record for each using SQL/MySQL?

**Interview script:**

“I would use `ROW_NUMBER()` with a window function. I partition by the business key, order each group by timestamp descending, and keep only row number one. That gives me the latest record for each key.”

**MySQL 8+ example:**

```sql
WITH ranked AS (
    SELECT
        column1,
        column2,
        ROW_NUMBER() OVER (
            PARTITION BY column1
            ORDER BY column2 DESC
        ) AS rn
    FROM my_table
)
SELECT
    column1,
    column2
FROM ranked
WHERE rn = 1;
```

If the table has additional columns, include them in the CTE and return them in the outer query.

If two rows for the same key have exactly the same timestamp, add a deterministic tie-breaker, such as an increasing record ID:

```sql
ROW_NUMBER() OVER (
    PARTITION BY column1
    ORDER BY column2 DESC, record_id DESC
)
```

---

## Storage and catalog

### 13. Why do we use Parquet? Why not another format?

**Interview script:**

“We use Parquet for analytical workloads because it is a columnar file format. If a query needs only a few columns from a wide table, Spark can read those columns instead of scanning every column.

Parquet also supports compression and encoding, has typed columns, and works well with distributed query engines. This can reduce storage consumption and I/O compared with text formats such as CSV or XML.

CSV and JSON are useful for data exchange and raw ingestion, especially when the source provides those formats. But for large-scale analytical tables, Parquet is generally more efficient.

In my FinOps project, Delta tables used Parquet data files on ADLS Gen2. Delta adds transaction management on top of those files.”

| Format | Common use | Consideration |
|---|---|---|
| Parquet | Analytics and large-scale processing | Columnar, typed, compression and column pruning |
| CSV | Simple exchange and raw files | Text-based; weak type/schema handling |
| JSON | Semi-structured data exchange | Flexible, but parsing can add overhead |
| XML | Hierarchical document exchange | Verbose and can require more parsing |
| Avro | Row-oriented serialization and event/data exchange | Useful schema evolution and streaming ecosystems |

### 14. What is a data catalog, and have you used it?

**Interview script:**

“A data catalog is a centralized metadata layer that helps users discover and understand data assets. It can contain table names, schemas, locations, ownership, descriptions, permissions and lineage information.

In a Databricks environment, Unity Catalog provides centralized governance for data and AI assets. It manages objects such as catalogs, schemas, tables, views, permissions and lineage.

I understand the role of the catalog in organizing and governing tables. I would describe my hands-on Unity Catalog work only to the extent I have actually configured or used it.”

If you have used Unity Catalog hands-on, add a concrete example such as creating or browsing a catalog/schema/table, granting permissions, or checking lineage. Do not claim administration experience if you only queried catalog-managed tables.

### 15. Where was the table data physically stored in your previous project?

**Interview script:**

“In my FinOps Dataverse project, the physical data was stored in Azure Data Lake Storage Gen2. The Delta tables used Parquet data files in ADLS Gen2, and the Delta transaction log was stored in the table’s `_delta_log` directory.

In my earlier e-Clinical project, the data was stored in Amazon S3 using Apache Iceberg tables and Parquet data files.

So, the catalog or metastore provides the table metadata and access layer, while the actual data files reside in cloud object storage.”

### 16. Are you aware that the Delta catalog isn't storage, only a data management interface?

**Interview script:**

“Yes. The catalog is not the physical storage layer. It manages metadata and governance information, such as table definitions, schemas, permissions and, depending on the catalog, lineage.

The actual Delta table data is stored as Parquet files in cloud storage such as ADLS Gen2 or S3. The Delta transaction log is also stored alongside the table data in the `_delta_log` directory.

For example, Unity Catalog can register and govern a table whose underlying storage is in ADLS Gen2. When I query the table by its catalog name, Databricks uses the metadata and permissions to access the underlying data.”

**Keep these concepts separate:**

- **Cloud storage:** Holds physical data files.
- **Delta Lake:** Table format and transaction log that manage table changes.
- **Catalog:** Organizes and governs table metadata and access.
- **Compute engine:** Spark/Databricks executes the query.

---

## Quick revision sheet

| Topic | One-line answer |
|---|---|
| Lookup | Reads data/configuration values from a source. |
| Get Metadata | Reads properties of a file, folder or dataset. |
| Tumbling Window | Tracks fixed time windows and supports dependencies and backfill. |
| Schedule Trigger | Runs at configured calendar times; does not automatically backfill missed dates. |
| Backfill | Explicitly process historical dates/windows, then resume regular scheduling. |
| Watermark | Saved processing position used to identify new or changed data. |
| Watermark types | Timestamp, sequence ID, CDC version, batch ID or composite key. |
| Small-file compaction | `OPTIMIZE table_name`. |
| Deletion-vector purge | `REORG TABLE ... APPLY (PURGE)`. |
| Obsolete-file cleanup | `VACUUM table_name` after retention/safety checks. |
| Latest row per key | `ROW_NUMBER() OVER (PARTITION BY key ORDER BY timestamp DESC)`. |
| Parquet | Columnar format optimized for analytical reads. |
| Catalog | Metadata, discovery, governance and access management. |
| Physical Delta storage | Parquet files and `_delta_log` in ADLS Gen2, S3 or other supported storage. |

## 45-second project introduction

“I have around three years of experience in data engineering, mainly working with PySpark, SQL, Azure Data Factory and Databricks.

In my current FinOps Dataverse project, I work on ingestion and transformation pipelines using ADF and Azure Databricks. We process financial data from sources such as Oracle and flat files, store it in ADLS Gen2 using Delta Lake, and prepare curated data for reporting. The platform handles more than 16 TB, and our storage and query optimization work improved report query latency by around 40% across more than 300 reports.

Earlier, I worked on an e-Clinical data platform using PySpark and Apache Iceberg on AWS S3, integrating data from Oracle, Snowflake and APIs.

My focus is on building reliable incremental pipelines, handling large datasets, optimizing Spark workloads and supporting production data flows.”

## Final interview tips

1. Start with a direct definition, then explain the reason, then give a project example.
2. For ADF trigger questions, distinguish what you configured hands-on from what you know conceptually.
3. For incremental loading, emphasize that the watermark advances only after successful processing and validation.
4. For performance questions, explain how you identified the bottleneck before describing the fix.
5. Be precise: `OPTIMIZE` is the normal small-file compaction command; `REORG ... APPLY (PURGE)` physically applies deletion-vector changes; `VACUUM` removes eligible obsolete files.
6. Do not say the catalog stores table data. Explain the difference between catalog metadata, Delta transaction log and physical Parquet files.
