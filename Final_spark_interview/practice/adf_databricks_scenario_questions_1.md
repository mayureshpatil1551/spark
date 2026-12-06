# ADF and Databricks: Scenario and Experience Questions (30 Q&A)

**Format:** L1 = short answer (10-15 sec). L2 = detailed answer (30-45 sec, speakable). Pseudo code / config where useful.

**Sections**
- A. Azure Data Factory (Q1-Q15)
- B. Databricks and PySpark (Q16-Q30)

## How to answer scenario questions
Use this order, and keep it under 45 seconds:
1. **Detect:** how you find the problem (logs, monitor, Spark UI)
2. **Fix:** what you changed
3. **Prevent:** what you added so it doesn't happen again
4. **Result:** one number or outcome

**Note:** the "In my project" lines use facts from your resume (FinOps Dataverse, eCDP, VoltGrid). Change the details to match what you really did.

---

# A. Azure Data Factory

### Q1. Your ADF pipeline failed halfway. What do you do?
**L1:** I find the failed activity and the error, fix the cause, and rerun from the failed activity. My pipelines are designed so a rerun is safe and creates no duplicates.

**L2:** First I open the Monitor tab and find which activity failed and why: source down, timeout, bad data, or permissions. If the cause was temporary, I use **"Rerun from failed activity"**, so the steps that already succeeded don't run again. If the failure was in the middle of a load, I need to be sure the rerun doesn't create duplicates, so I design for it: the watermark is updated only after the load succeeds, and the load either overwrites its partition or does a MERGE on the key. I also check the data after the rerun with a count check. For prevention I add retries on temporary errors and an alert on failure.

In my project, our incremental loads updated the watermark only as the last step, so a half-failed run never skipped data.

```
Lookup(old_watermark)
  -> Copy (WHERE modified > old_watermark)
  -> Databricks MERGE (idempotent)
  -> Stored Proc: update watermark = new_max     # last step, only on success
On any failure -> Web activity: send alert
```

### Q2. How do you make ADF pipelines idempotent and restartable?
**L1:** Every run should give the same result when repeated. I use parameters for the date or window, overwrite or MERGE instead of blind append, and update the watermark last.

**L2:** The idea is: if the same pipeline runs twice for the same input, nothing is duplicated. I pass the load date or window as a pipeline parameter, so a rerun reads the exact same slice. In the sink, I overwrite that partition or MERGE on a business key, instead of appending. I keep a control table with run status per source and batch, and the pipeline checks it first. The watermark moves forward only after a successful load. With this design, restarts and backfills are simple reruns.

```
param: load_date
read slice  : WHERE load_date = @{pipeline().parameters.load_date}
write       : replaceWhere load_date = '<load_date>'   (or MERGE on key)
control tbl : INSERT run(source, load_date, status='SUCCESS') at the end
```

### Q3. How do you optimize an ADF pipeline?
**L1:** Run independent work in parallel, tune Copy Activity (parallel copies and DIUs), pull only incremental data, and push heavy transformation to Databricks.

**L2:** I look at where the time goes in the Monitor details: queue time, transfer time, or source read time. Then: (1) **load incrementally** instead of full loads; (2) run independent sources in parallel with **ForEach** (batch count); (3) tune Copy Activity with **parallel copies**, **DIUs**, and a **partition option** for big tables; (4) copy to Parquet instead of CSV where possible; (5) avoid row-by-row logic in ADF, and do heavy transformations in Databricks; (6) use a self-hosted IR sized properly for on-prem sources. In FinOps, the config-driven design and incremental loading brought run time down about 30%.

```
ForEach(sources) batchCount = 10  (parallel)
  Copy: parallelCopies = auto/N, DIU = auto/N,
        source partitionOption = DynamicRange (on numeric/date column)
```

### Q4. What major challenges did you face in ADF and how did you resolve them?
**L1:** The main ones were API pagination and throttling, slow loads from large source tables, and too many one-off pipelines. I solved them with pagination rules and retries, partitioned copies and incremental loads, and a config-driven framework.

**L2:** I use this structure: challenge, fix, result.
- **API data (VoltGrid):** the API returned data in pages and sometimes failed. I used pagination rules and incremental loading, so I made fewer calls, and I added retries for temporary errors.
- **Large Oracle and file loads (FinOps):** full loads were slow. I moved to incremental loading, which cut run time by about 30%.
- **Too many pipelines:** each new source meant a new pipeline. I built a configuration-driven framework, so adding a source became a config entry, and onboarding efficiency improved by about 50%.
- **Credentials:** I moved secrets into Key Vault, so nothing was hard-coded.

### Q5. How do you implement incremental loading in ADF?
**L1:** Keep a watermark (last loaded timestamp or ID), pull only rows newer than it, then update the watermark after a successful load.

**L2:** I store the watermark in a control table. A Lookup activity reads it, and the Copy Activity uses it in a dynamic query. After the load succeeds, a Stored Procedure activity writes the new max value. Two cautions: a timestamp can't capture **hard deletes**, so for that I need CDC or a key comparison. And **late-arriving rows** can be missed, so I sometimes read with a small overlap window and MERGE on the key. In VoltGrid I did incremental loading from the REST API to avoid pulling all the data each time.

```
Query: SELECT * FROM src
       WHERE modified_date > '@{activity('LookupWM').output.firstRow.wm}'
After success: UPDATE control SET wm = (SELECT MAX(modified_date) FROM staged)
```

### Q6. How do you handle errors, retries and alerts in ADF?
**L1:** Activity retry policies for temporary failures, failure paths for cleanup and alerts, and monitoring with alerts for the team.

**L2:** On each activity I set **retry count and interval** for temporary errors like timeouts. For logic, I use dependency paths: **On Success**, **On Failure** and **On Completion**. On failure I log the error into a control table (pipeline name, run ID, message) and send an alert with a Web activity (for example to email or Teams through a Logic App). I also use Azure Monitor alerts on failed runs. For data errors, Copy Activity fault tolerance can skip bad rows and write them to a log file, but I do that only when the business accepts it.

```
Copy --(On Failure)--> Stored Proc: log_error(@{pipeline().RunId}, @{activity('Copy').error.message})
                  --> Web: send_alert(...)
```

### Q7. How did you build a configuration-driven framework in ADF?
**L1:** One generic pipeline reads a config table, and loops over the sources. Adding a new source means adding a row of config, not building a new pipeline.

**L2:** The config table has one row per source: source type, connection, table or file path, target path, load type (full or incremental), watermark column, and an active flag. A **Lookup** reads the active rows, and a **ForEach** runs the same parameterized pipeline for each. Datasets and linked services are parameterized. This cut new-source onboarding effort by about 50% and made the pipelines consistent and easy to maintain.

```
Lookup(config WHERE active=1)
ForEach(row):
   Execute Pipeline "generic_ingest"
        params: source=row.source, path=row.path, load_type=row.load_type, wm_col=row.wm_col
```

### Q8. How did you handle REST API pagination in ADF?
**L1:** I used Copy Activity pagination rules (next-page URL or page parameter), or a loop with an Until activity when the API needed custom logic.

**L2:** The REST connector in Copy Activity supports **pagination rules**: it can follow a next-link from the response, or increase a query parameter such as page number or offset, and it stops at an end condition. If the logic is more complex, I use a **Web activity inside an Until loop** with a pipeline variable for the page or token. I add a timeout and retries, respect rate limits, and land the raw JSON in ADLS (Bronze), so I never need to call the API twice for the same data.

```
Until(@equals(variables('hasMore'), false))
   Web: GET /charging?page=@{variables('page')}
   Copy/Sink: raw JSON -> bronze/
   Set variable: page = page + 1
   Set variable: hasMore = (response.next != null)
```

### Q9. How do you secure credentials and access in ADF?
**L1:** No passwords in pipelines. I store secrets in Azure Key Vault, use a service principal or managed identity, and reference them in linked services.

**L2:** Linked services connect to Key Vault, and read secrets at runtime, so nothing sensitive is in the pipeline JSON or in Git. For Azure resources I prefer **managed identity** or a **service principal** (Microsoft Entra ID) with least-privilege roles, for example only the storage permissions required. I also separate dev, test and prod Key Vaults. In VoltGrid, I used a service principal and Key Vault to call the API and Azure resources securely.

### Q10. How do you parameterize pipelines and datasets?
**L1:** I add parameters to the pipeline, dataset and linked service, and fill them using dynamic expressions.

**L2:** Instead of hard-coding table names and paths, I define parameters like `source_name`, `folder` and `load_date`, and pass them from a trigger or from a parent pipeline. Expressions like `@pipeline().parameters.load_date` and `@concat('bronze/', item().name)` build paths at runtime. This allows one pipeline to serve many sources and environments.

```
Dataset path : @concat('bronze/', dataset().source, '/', dataset().load_date)
Pipeline use : @pipeline().parameters.load_date
ForEach item : @item().table_name
```

### Q11. How do you copy a very large table (for example from Oracle) efficiently?
**L1:** Use incremental loading where possible, and for the rest use partitioned parallel copy, and enough integration runtime capacity.

**L2:** For a big table I avoid one single long query. In Copy Activity I turn on the source **partition option** (physical partitions or dynamic range on a numeric or date column), and set **parallel copies** so several chunks load at once. I use a properly sized **self-hosted integration runtime** for on-prem sources, with enough network bandwidth. I land into Parquet, and I run it in a quiet window to protect the source system. After loading, I validate counts against the source.

```
Copy Activity (Oracle -> ADLS Parquet)
   partitionOption : DynamicRange (column = ID, lower/upper from Lookup)
   parallelCopies  : 8
   sink format     : Parquet
```

### Q12. Schedule trigger vs tumbling window vs event trigger?
**L1:** Schedule runs at set times. Tumbling window runs for fixed time slices, supports backfill and dependencies. Event trigger runs when a file arrives.

**L2:** A **schedule trigger** is simple, good for "run at 2 AM". A **tumbling window** gives non-overlapping windows with a start and end time passed to the pipeline, can retry per window, can run past windows (backfill), and can depend on other windows. That makes it best for incremental, time-sliced loads. A **storage event trigger** starts when a blob is created, useful for file-driven loads. I choose based on how the data arrives.

### Q13. How does ForEach parallelism work, and what are its limits?
**L1:** ForEach can run iterations in parallel using a batch count (default 20, maximum 50), or sequentially. You can't nest a ForEach directly inside another ForEach.

**L2:** I use parallel mode for independent sources, with a batch count that doesn't overload the source or sink. Sequential mode is for steps that depend on order. To get a nested loop, I call a child pipeline with Execute Pipeline from the outer ForEach. I also remember that pipeline variables are shared across parallel iterations, so I avoid updating the same variable inside a parallel ForEach.

### Q14. How do you monitor pipelines and meet an SLA?
**L1:** ADF Monitor for run status, Azure Monitor and Log Analytics for history and alerts, and a control table for business-level status.

**L2:** I send ADF diagnostic logs to Log Analytics, so I can query failures and durations over time. I set alerts on failed runs and on runs that take longer than normal. In my control table I log start time, end time and row counts per run, so I can check data freshness against the SLA. I review the trend of run times, so I can fix slowdowns before they miss a deadline. In eCDP we kept pipeline availability at 99.9%.

### Q15. A source file is late or missing. How do you handle it?
**L1:** Check for the file first. If it isn't there, wait and retry for a limited time, then alert and skip downstream steps.

**L2:** I use a **Get Metadata** (exists) check or a **Validation** activity that waits for the file up to a timeout. If it arrives, the pipeline continues. If not, it fails in a controlled way, sends an alert and marks the batch as not loaded in the control table, so downstream jobs don't run on incomplete data. I also check the file's size and row count, so a half-written or empty file doesn't get loaded.

```
Validation(file exists, timeout=2h, sleep=5min)
   On Success -> Copy -> Process
   On Failure -> log "MISSING FILE" -> Web alert -> stop downstream
```

---

# B. Databricks and PySpark

### Q16. Your Databricks job failed halfway. What happens and what do you do?
**L1:** Delta writes are atomic, so a failed write doesn't leave half the data. I fix the cause, then rerun only the failed task. The job is idempotent, so it is safe.

**L2:** A Delta write either commits fully or not at all, so readers never see partial data. I look at the driver and executor logs and the Spark UI for the cause: out of memory, a bad record, a permission issue or a lost node. Then in Workflows I use **Repair run**, which reruns only the failed tasks. Because I load with MERGE or overwrite-by-partition, the rerun doesn't create duplicates. For long jobs, I split them into smaller tasks, so a failure costs less time. I add retries for temporary errors, and an alert.

```python
# idempotent write: rerun gives same result
(df.write.format("delta").mode("overwrite")
   .option("replaceWhere", f"load_date = '{load_date}'")
   .saveAsTable("silver.orders"))
```

### Q17. How do you optimize a Databricks / PySpark pipeline?
**L1:** I measure in the Spark UI first, then fix the biggest bottleneck: partitioning, skew, joins, small files, or reading too much data.

**L2:** My checklist:
1. **Read less:** select only needed columns, filter early, use partition pruning, and process incrementally.
2. **Joins:** broadcast small tables, and fix skew.
3. **Partitions:** match partition count to data size, and turn on AQE.
4. **Write layout:** avoid small files, compact, and use Z-Order or clustering on common filters.
5. **Avoid Python UDFs:** use built-in functions.
6. **Cluster:** right-size it, and use Photon where it helps.
In eCDP, partition tuning took a core pipeline from 4 hours to 58 minutes.

```python
spark.conf.set("spark.sql.adaptive.enabled", "true")
df = spark.table("fact").select("id", "amt", "dt").filter("dt >= '2026-01-01'")
out = df.join(broadcast(dim), "id")
```

### Q18. What major challenges did you face in Databricks and how did you solve them?
**L1:** Slow pipelines from poor partitioning, duplicate and dirty data, slow reports, and large-scale migration. I solved them with partition tuning, dedupe and validation rules, Z-Ordering and compaction, and phased migration with checks.

**L2:**
- **Slow pipeline (eCDP):** a core pipeline took 4 hours. I used the Spark UI to find uneven partitions and changed the partitioning, bringing it to 58 minutes.
- **Slow reports (FinOps):** I compacted files and used Z-Ordering on the common filters, and query latency across 300+ reports dropped by 40%.
- **Data quality:** I built deduplication and business-rule validation in PySpark, so only trusted data reached Gold.
- **Large migration:** I migrated 20+ TB to Iceberg in phases with validation after each table, and had zero data loss.

### Q19. How do you handle data skew?
**L1:** Detect it in the Spark UI (one task much slower than the rest), then use AQE skew join, broadcast, or salting.

**L2:** Skew means a few keys hold most of the data, so a few tasks do most of the work. In the stage summary, max task time is far above the median. For moderate skew, **AQE skew join** splits big partitions automatically. If one side is small, I **broadcast** it. For an extremely hot key, I use **salting**: add a random suffix to the hot key on the big side and replicate the small side. I also check whether many null keys are the cause, and handle them separately.

```python
# salting
big   = big.withColumn("salt", (rand() * 10).cast("int"))
small = small.crossJoin(spark.range(10).withColumnRenamed("id", "salt"))
joined = big.join(small, ["key", "salt"])
```

### Q20. How do you troubleshoot an OutOfMemory error?
**L1:** First decide whether it's the driver or an executor. Then reduce the data per task, avoid collect and big broadcasts, or increase memory.

**L2:** **Driver OOM** usually comes from `collect()`, `toPandas()`, or a very large broadcast. I remove those or reduce the data first. **Executor OOM** usually comes from skew, very big partitions, or heavy shuffles. I increase the partition count so each task is smaller, fix skew, cache less, and select fewer columns. If needed, I use nodes with more memory per core. I confirm with the Spark UI: look at spill, GC time and the largest tasks.

### Q21. How do you fix the small files problem?
**L1:** Use optimized writes and auto compaction, and run OPTIMIZE regularly.

**L2:** Many small files make reads slow because there is lots of file listing and many tiny tasks. They come from frequent small writes, streaming, or too many partitions. I turn on **optimized write** and **auto compaction**, run `OPTIMIZE` on a schedule, and avoid partitioning on high-cardinality columns. I check health with `DESCRIBE DETAIL`: if the average file size is tiny, I compact.

```sql
ALTER TABLE t SET TBLPROPERTIES (
  delta.autoOptimize.optimizeWrite = true,
  delta.autoOptimize.autoCompact   = true);
OPTIMIZE t;
```

### Q22. How do you implement incremental processing in Databricks?
**L1:** Process only new or changed records using a watermark or Auto Loader, and MERGE them into the target.

**L2:** For new files I use **Auto Loader**, which remembers processed files. For table-to-table, I filter by a watermark column. I deduplicate the batch (latest record per key), then **MERGE** into Silver. To limit work, I add a partition or date filter in the MERGE condition. In FinOps, incremental loading cut pipeline run time by about 30%.

```python
new = spark.table("bronze.orders").filter(col("load_ts") > last_ts)
w = Window.partitionBy("order_id").orderBy(col("updated_at").desc())
latest = new.withColumn("rn", row_number().over(w)).filter("rn = 1").drop("rn")

MERGE INTO silver.orders t USING latest s ON t.order_id = s.order_id
WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
```

### Q23. Why Iceberg in eCDP, and how did you keep Iceberg and Snowflake consistent?
**L1:** Iceberg is an open table format that many engines can read. For dual-target delivery, I sent the same validated data to both targets and compared them afterwards.

**L2:** Iceberg gives ACID tables, snapshots, schema evolution and partition evolution on object storage, and it is engine-neutral, so different tools can use the same data. For the dual-target pipeline (Iceberg and Snowflake), I created the curated dataset once and wrote it to both targets in the same run from the same dataframe, so they get identical data. Then I validated row counts and key totals on both sides. If one write failed, the run was marked failed and rerun, using idempotent writes so the successful side wasn't duplicated.

```python
curated = transform(raw).cache()
write_iceberg(curated, "iceberg.db.tesla")        # target 1
write_snowflake(curated, "TESLA")                 # target 2
assert count_iceberg() == count_snowflake()       # consistency check
```

### Q24. How do you check data quality and reconcile?
**L1:** Rules for nulls, duplicates and ranges at Silver, and count and total checks between source and target after each load.

**L2:** At Silver, I check not-null keys, uniqueness, valid types and ranges. Bad rows go to a quarantine table with the reason, so the pipeline continues. After each load, I **reconcile**: compare row counts and key sums between source and target, and alert on a mismatch. I log the results per run to track quality over time. This is how we kept trusted data for finance and pharma users.

```python
bad  = df.filter(col("id").isNull() | (col("amount") < 0))
good = df.exceptAll(bad)
bad.withColumn("reason", lit("null id or negative amount")).write.mode("append").saveAsTable("quarantine.orders")

assert src.count() == tgt.count()
```

### Q25. How did you make reports faster (the 40% latency improvement)?
**L1:** I looked at how reports query the data, compacted files, and used Z-Ordering and clustering on the filter columns.

**L2:** First I measured: file count and size, and which columns the reports filter on most. I found many small files and a layout not matching the filters. So I ran file compaction, and Z-Ordered the tables on the common filter columns (for example company and date), so Delta could skip unneeded files. I also tuned the SQL used in reporting and validation in Azure SQL. I compared query times before and after on the same reports, and latency fell by 40% across 300+ reports.

```sql
DESCRIBE DETAIL finance.gl_balance;
OPTIMIZE finance.gl_balance ZORDER BY (company_code, posting_date);
```

### Q26. How do you reduce Databricks cost?
**L1:** Use job clusters, autoscaling, auto-termination, spot workers, and process only what is needed.

**L2:** For scheduled jobs I use **job clusters**, which are cheaper than all-purpose clusters and shut down after the run. I set **autoscaling** and **auto-termination** for interactive work. I use **spot instances** for workers, with an on-demand driver. I save compute by reading fewer columns, processing incrementally, and avoiding repeated full reloads. I also remove unused clusters and check usage regularly.

### Q27. A job that used to take 30 minutes now takes 3 hours. How do you debug it?
**L1:** Compare the slow run with a fast run in the Spark UI: input size, skew, spill, join type and cluster changes.

**L2:** I check in order: (1) Did the **input size** grow? (2) In the slow stage, is one task much slower (**skew**)? (3) Is there **shuffle spill** to disk? (4) Did the **join strategy** change, for example broadcast to sort-merge? (5) Are there **many small files** now? (6) Did the cluster change, or did spot nodes get lost, or other jobs share it? Finding the stage that changed points me to the cause, and then I apply the matching fix.

### Q28. How do you backfill data or roll back a bad load?
**L1:** For backfills, run the same code with a date range in chunks. For rollback, use Delta time travel and `RESTORE`.

**L2:** The pipeline takes a date range as a parameter. I backfill chunk by chunk (day or month) with overwrite-by-partition, validate counts after each chunk, and run on its own cluster so daily loads aren't hurt. If a bad load reached a table, I can use `DESCRIBE HISTORY` to find the good version and `RESTORE` the table to it. Then I fix the logic and reload.

```sql
DESCRIBE HISTORY silver.orders;
RESTORE TABLE silver.orders TO VERSION AS OF 42;
```

### Q29. How do you connect ADF and Databricks, and pass parameters?
**L1:** Use the Databricks Notebook activity in ADF, pass values through base parameters, and return a result from the notebook.

**L2:** In ADF, the Notebook activity uses a Databricks linked service (the token can be stored in Key Vault). I pass parameters such as `load_date` and `source` as **base parameters**, and the notebook reads them with widgets. At the end, the notebook returns a status or row count with `dbutils.notebook.exit`, and ADF reads it from the activity output, for example to decide the next step or to log it.

```python
# Databricks notebook
dbutils.widgets.text("load_date", "")
load_date = dbutils.widgets.get("load_date")
...
dbutils.notebook.exit(json.dumps({"status": "OK", "rows": rows}))

# ADF expression to use the result
@activity('RunNotebook').output.runOutput
```

### Q30. Explain your Medallion architecture. What happens in each layer?
**L1:** Bronze is raw data as received. Silver is cleaned, deduplicated and validated. Gold is business-ready data for reporting.

**L2:** **Bronze** stores raw data from Oracle, files and APIs with load metadata, so I can always reprocess. **Silver** applies cleansing, type casting, deduplication, null handling and business rules, and quarantines bad records. **Gold** has aggregated, business-friendly tables for analytics and reporting, tuned with Z-Ordering and compaction. Each layer has a clear purpose, and data lineage and quality checks run between layers. In FinOps we used this to deliver trusted data for self-service finance analytics.

```
Bronze : raw copy + load_ts, source_file          (append-only)
Silver : cast types -> dedupe -> validate -> MERGE (clean, trusted)
Gold   : joins + aggregates for reports            (optimized for queries)
```

---

# Quick Revision

| Question type | Core idea |
|---|---|
| Failed halfway | rerun from failed activity or Repair run + idempotent load + watermark last |
| Optimize | measure first, read less, fix partitions/skew, compact files |
| Major challenge | challenge, fix, number (4h to 58 min, 40%, 50%, 30%) |
| Incremental | watermark + MERGE, handle deletes and late data |
| Errors | retries, failure path, log table, alert |
| Quality | quarantine bad rows, reconcile counts and totals |
| Cost | job clusters, autoscaling, spot, incremental |
