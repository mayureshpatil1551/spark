# ADF and Databricks: Interview Prep for 4-6 Years Experience

**Contents**
1. Top 10 ADF activities I used (purpose, how to use, input, output)
2. Two detailed PySpark optimization scenarios
3. Two ADF failures and how I solved them (all steps)
4. Two Databricks failures and how I solved them (all steps)

**How to use this file**
- The **headline facts and numbers** come from your resume: 4 hours to 58 minutes, 26+ TB, 20+ TB, 30% faster runs, 40% lower latency, 300+ reports, 50% onboarding, 10M+ records/day, 99.9% availability.
- The **detailed steps** (what you checked, what you changed) are written the way these problems are normally solved. **Change them to match what you really did**, because at 4-6 years the interviewer will ask "show me the exact config" and "what did you do next?".
- The two failure scenarios in each section are realistic examples. Use one only if it matches your real experience, or adapt it.
- Answer order for scenarios: **Situation, Symptoms, Root cause, Fix (steps), Prevention, Result.**

---

# PART 1: Top 10 ADF Activities I Used

## Summary table

| # | Activity | Used for | Key output |
|---|---|---|---|
| 1 | Lookup | read config, watermark, row counts | `firstRow` or `value[]` |
| 2 | ForEach | loop over sources/files in parallel | none (runs inner activities) |
| 3 | Copy Activity | move data source to ADLS/SQL | `rowsRead`, `rowsCopied`, `copyDuration` |
| 4 | Web Activity | call REST API, get token, send alert | response JSON |
| 5 | Set Variable / Append Variable | page number, flags, token | pipeline variable value |
| 6 | Get Metadata | check file exists, size, schema | `exists`, `size`, `structure`, `childItems` |
| 7 | If Condition | branch on a check | true/false branch |
| 8 | Execute Pipeline | call child pipeline, reuse logic | child `pipelineRunId` |
| 9 | Databricks Notebook | run PySpark transformation | `runOutput` |
| 10 | Stored Procedure | update watermark, write logs | none (side effect in SQL) |

Also used when needed: **Until** (pagination loop), **Validation** (wait for a file), **Wait**.
Supporting pieces: **Linked Services** (with Key Vault), **Datasets**, **Parameters**, **Azure Integration Runtime**.

---

### 1. Lookup Activity
**Purpose:** Read small data from a source and use it in later steps: config rows, last watermark, a count.

**How to use:** Point it at a dataset (or write a query). Tick "First row only" for a single value. Use the output in expressions in later activities.

**Input:** a SQL query or table, for example `SELECT * FROM etl_config WHERE active = 1`.
**Output:** `firstRow` (one row) or `value` (array of rows).
**Limit to remember:** about 5,000 rows and 4 MB output, so only use it for small data like config.

```
Activity: LookupConfig  (First row only = false)
Query   : SELECT source_name, table_name, wm_col, load_type FROM etl_config WHERE active = 1
Use     : @activity('LookupConfig').output.value          -> feeds ForEach items
Single  : @activity('LookupWM').output.firstRow.last_wm   -> the watermark value
```

### 2. ForEach Activity
**Purpose:** Run the same steps for each item, for example each source in the config table. This is the heart of a config-driven framework.

**How to use:** Set `Items` to an array expression. Choose Sequential or parallel with a Batch count (default 20, max 50). Put the inner activities inside.

**Input:** an array, for example `@activity('LookupConfig').output.value`.
**Output:** no direct data, it runs the inner activities for each item. Use `@item()` inside.
**Notes:** You can't nest ForEach in ForEach directly, so use Execute Pipeline. Don't write to the same pipeline variable from parallel iterations.

```
ForEach  items = @activity('LookupConfig').output.value
         batchCount = 10
   -> Execute Pipeline "generic_ingest"
        source = @item().source_name
        table  = @item().table_name
        wm_col = @item().wm_col
```

### 3. Copy Activity
**Purpose:** The main data movement: Oracle, flat files (CSV/XML) and REST API into ADLS Gen2, and curated data into Azure SQL.

**How to use:** Choose a source dataset and a sink dataset (both parameterized), set the query or file path, and tune performance (parallel copies, DIUs, partition option). Use an Integration Runtime that can reach the source.

**Input:** source dataset plus query/path, sink dataset, mapping (or none for dynamic), settings.
**Output:** `rowsRead`, `rowsCopied`, `dataRead`, `dataWritten`, `copyDuration`, `throughput`, `errors`.

```
Source : Oracle, query = SELECT * FROM @{item().table_name}
                          WHERE @{item().wm_col} > '@{activity('LookupWM').output.firstRow.last_wm}'
Sink   : ADLS Gen2 Parquet  /bronze/@{item().source}/@{pipeline().parameters.load_date}/
Tune   : parallelCopies = 8, partitionOption = DynamicRange (big tables)
Check  : @activity('Copy').output.rowsCopied    -> log to control table
```

### 4. Web Activity
**Purpose:** Call a REST API (get a token, fetch a page of data, trigger something), and send failure alerts to a webhook or Logic App.

**How to use:** Set URL, method, headers and body. For secure calls, get the secret from Key Vault (also with a Web activity or a linked service), and pass it in the header.

**Input:** URL, method (GET/POST), headers (for example `Authorization: Bearer ...`), body.
**Output:** the response JSON, used as `@activity('Web').output` (for example `output.access_token`, `output.next`).

```
Web: GetToken   POST https://login.../token   body = client_id + secret(from Key Vault)
Web: GetPage    GET  https://api/.../charging?page=@{variables('page')}
                header Authorization = Bearer @{activity('GetToken').output.access_token}
Use  : @activity('GetPage').output.results   /   .next
```

### 5. Set Variable / Append Variable
**Purpose:** Hold a value during the run: current page number, "has more data" flag, token, list of failed files.

**How to use:** Declare the variable in the pipeline, then set it with an expression. Use it in later activities.

**Input:** an expression, for example `@add(int(variables('page')), 1)`.
**Output:** the updated variable. Read it with `@variables('page')`.
**Note:** A Set Variable can't reference itself in the same expression, so I use a temp variable to increment (`temp = page + 1`, then `page = temp`).

```
Set temp  = @add(int(variables('page')), 1)
Set page  = @variables('temp')
Set more  = @not(empty(activity('GetPage').output.next))
```

### 6. Get Metadata Activity
**Purpose:** Check a file or folder before processing: does it exist, size, last modified, column structure, list of files.

**How to use:** Choose a dataset, then add "Field list" items: Exists, Size, Last modified, Child items, Structure, Column count.

**Input:** a dataset (file or folder) and the field list.
**Output:** the chosen fields, for example `@activity('GetMeta').output.exists`, `.childItems`, `.columnCount`, `.structure`.

```
GetMeta (dataset = landing file)  fields = Exists, Size, ColumnCount
If Condition:  @and(activity('GetMeta').output.exists,
                    equals(activity('GetMeta').output.columnCount, 12))
```

### 7. If Condition
**Purpose:** Decide the path: file present or missing, schema matches or not, row count zero or not.

**How to use:** Write a boolean expression. Add activities to the True and False branches.

**Input:** boolean expression.
**Output:** runs one branch (no data output).

```
If  @greater(activity('Copy').output.rowsCopied, 0)
    True : continue to Databricks notebook
    False: log "no new data", skip
```

### 8. Execute Pipeline
**Purpose:** Call a child pipeline, to reuse logic (a generic ingest pipeline) and to work around the no-nested-ForEach rule.

**How to use:** Choose the child pipeline, pass parameters, and tick "Wait on completion".

**Input:** child pipeline name and parameter values.
**Output:** `pipelineName`, `pipelineRunId` (and child failure surfaces to the parent if you wait for completion).

```
Execute Pipeline "generic_ingest"  waitOnCompletion = true
   params: source, table, wm_col, load_date
```

### 9. Databricks Notebook Activity
**Purpose:** Run the PySpark transformation (Bronze to Silver to Gold) after the data lands.

**How to use:** Use a Databricks linked service (token or managed identity; secret from Key Vault). Set the notebook path, pass **base parameters**, and read the result.

**Input:** notebook path, base parameters (`load_date`, `source`), cluster settings (job cluster or existing).
**Output:** `runOutput` (whatever the notebook returns with `dbutils.notebook.exit`), and `runPageUrl` (link to the run for debugging).

```
Notebook: /Repos/etl/silver_orders
baseParameters: load_date=@{pipeline().parameters.load_date}, source=@{item().source}

# inside notebook
load_date = dbutils.widgets.get("load_date")
...
dbutils.notebook.exit(json.dumps({"status": "OK", "rows": n}))

# ADF reads it
@json(activity('RunNotebook').output.runOutput).rows
```

### 10. Stored Procedure Activity
**Purpose:** Update the watermark after success, and write run logs and errors to a control table in Azure SQL.

**How to use:** Choose the Azure SQL linked service, the procedure name and its parameters.

**Input:** procedure name and parameters.
**Output:** no useful data, the work is the change in the database.

```
Stored Proc: usp_update_watermark
   @source   = @{item().source_name}
   @new_wm   = @{activity('LookupMax').output.firstRow.max_wm}
   @run_id   = @{pipeline().RunId}
# Always the LAST step on the success path
```

### Putting it together (60-second explanation for the interview)
"My pipelines are config-driven. A **Lookup** reads the active sources, a **ForEach** loops over them and calls a child pipeline with **Execute Pipeline**. Inside, a **Lookup** gets the watermark, a **Copy Activity** pulls only new data into Bronze, and a **Databricks Notebook** activity transforms it. At the end a **Stored Procedure** updates the watermark and the log. If anything fails, the failure path writes the error and a **Web activity** sends an alert. For REST APIs, I used **Web activity** with an **Until** loop and **Set Variable** for pagination."

```
Lookup(config) -> ForEach(source)
    -> Execute Pipeline(generic_ingest):
         Lookup(watermark) -> Copy(source -> bronze)
           -> If(rowsCopied > 0) -> Databricks Notebook(silver/gold)
           -> Stored Proc(update watermark + log)
         On Failure -> Stored Proc(log error) -> Web(alert)
```

---

# PART 2: Two Detailed PySpark Optimization Scenarios

## Scenario 1: Core pipeline from 4 hours to 58 minutes (eCDP, partition tuning)

**Situation:** In the e-Clinical Data Platform, a core PySpark pipeline processing large pharmaceutical datasets took about 4 hours. Downstream teams needed the data earlier, and a failure meant another 4 hours of waiting.

**Symptoms (what I saw in the Spark UI):**
- A few stages took most of the time, and they were shuffle-heavy (joins and aggregations).
- In those stages, task times were uneven: max task time was much more than the median.
- Partition count did not match the data size, and the output had many small files.

**Root cause:** Poor partitioning. Data was not distributed evenly on the join key, and the shuffle partition count was not sized for the data.

**Fix (step by step):**
1. **Measure first.** Open the Spark UI, list stages by duration, and check the task summary (min, median, max) and shuffle read/spill.
2. **Read less.** Select only the needed columns and filter early, so less data enters the shuffle.
3. **Right-size partitions.** Calculate the partition count from data volume: target about 128-200 MB per partition.
4. **Repartition on the join key** before the heavy join, so work is spread evenly.
5. **Broadcast small dimension tables** to avoid shuffling the big side.
6. **Turn on AQE**, so Spark coalesces small shuffle partitions and handles moderate skew at runtime.
7. **Write with a partition layout that matches how the data is read**, and avoid tiny files.
8. **Validate.** Compare row counts and key totals between old and new output.

**Pseudo code:**
```python
# 1) sizing: target ~128-200 MB per partition
data_mb       = estimate_size_mb(fact)                 # from DESCRIBE DETAIL / file sizes
num_partitions = max(200, int(data_mb / 150))

# 2) read less
fact = (spark.read.table("src.fact")
             .select("id", "key", "amount", "load_date")      # needed columns only
             .filter("load_date >= '2026-01-01'"))            # early filter

# 3) AQE
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")

# 4) repartition on join key + 5) broadcast small table
dim    = spark.read.table("src.dim_small")
joined = (fact.repartition(num_partitions, "key")
              .join(broadcast(dim), "key"))

# 6) write matching read pattern, avoid small files
(joined.write.format("iceberg")
       .partitionBy("load_date")
       .mode("overwrite").save(target))

# 7) validate
assert old_df.count() == new_df.count()
assert old_df.agg(sum("amount")).first() == new_df.agg(sum("amount")).first()
```

**Result:** Runtime dropped from **4 hours to 58 minutes** (about 75% faster), output unchanged.

**Spoken script:**
"In eCDP, one core pipeline took around four hours. I started with the Spark UI instead of guessing. Two or three stages took most of the time, they were shuffle-heavy, and the task times were uneven: some tasks ran much longer than the median. The partition count also didn't match the data size, so some tasks were overloaded and others were tiny.

I fixed it in steps. First I reduced the data entering the shuffle: only needed columns and an early filter. Then I sized the partitions from the data volume, aiming for about 128 to 200 MB each, and repartitioned on the join key so the work was evenly spread. For small dimension tables I used broadcast joins to avoid shuffling the big side. I turned on AQE so Spark could coalesce small partitions and handle moderate skew at runtime. I also changed the output partitioning to match how the data is read, so we didn't create tiny files.

Before closing, I compared counts and key totals against the old output to be sure nothing changed. The pipeline went from four hours to 58 minutes, about 75% faster."

**Likely follow-ups:**
- *How did you choose the partition count?* Data size divided by target size, then confirmed in the Spark UI that task sizes were even.
- *What if one key is extremely hot?* AQE skew join first, then salting for a very hot key.
- *Why not just add more nodes?* More nodes don't fix uneven partitions: the slowest task still decides stage time.

---

## Scenario 2: Full reload to incremental load, then layout tuning (FinOps Dataverse)

**Situation:** FinOps Dataverse handled large financial datasets (26+ TB migrated). Reloading full tables each run was slow, and the 300+ business reports on the curated data were slow too.

**Symptoms:**
- Pipeline runs processed the whole table even if only a small part changed.
- MERGE and rewrite steps scanned many files.
- Report queries on Delta/Azure SQL were slow, and the table had many small files.

**Root cause:** (1) No incremental logic, so unchanged data was reprocessed. (2) Data layout did not match query filters, with many small files.

**Fix (step by step):**
1. **Incremental loading.** Keep a watermark, and read only new and changed records.
2. **Deduplicate the batch** (latest record per key) before writing.
3. **MERGE with a partition/date predicate**, so Delta only touches the affected files.
4. **Compact small files** (optimized write, auto compaction, OPTIMIZE).
5. **Z-Order / cluster** on the columns that reports filter on.
6. **Tune the validation and reporting SQL** in Azure SQL Database.
7. **Measure before and after** on the same workload.

**Pseudo code:**
```python
# 1) incremental read
new = (spark.table("bronze.gl_lines")
            .filter(col("load_ts") > last_watermark))

# 2) dedupe: latest per key
w = Window.partitionBy("line_id").orderBy(col("updated_at").desc(), col("load_ts").desc())
latest = new.withColumn("rn", row_number().over(w)).filter("rn = 1").drop("rn")

# 3) MERGE with partition predicate (prunes files)
dates = [r[0] for r in latest.select("posting_date").distinct().collect()]
date_list = ",".join(f"'{d}'" for d in dates)
spark.sql(f"""
  MERGE INTO silver.gl_lines t USING latest s
  ON  t.line_id = s.line_id AND t.posting_date IN ({date_list})
  WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
  WHEN NOT MATCHED THEN INSERT *""")

# 4+5) layout for reports
spark.sql("ALTER TABLE gold.gl_balance SET TBLPROPERTIES (delta.autoOptimize.optimizeWrite=true, delta.autoOptimize.autoCompact=true)")
spark.sql("OPTIMIZE gold.gl_balance ZORDER BY (company_code, posting_date)")

# 7) update watermark last
update_watermark(latest.agg(max("load_ts")).first()[0])
```

**Result:** Incremental loading cut pipeline run time by about **30%**. Compaction plus Z-Ordering and SQL tuning cut query latency by **40%** across **300+ reports**.

**Spoken script:**
"In FinOps we had large financial tables, and two problems: the pipelines reprocessed too much, and the reports were slow. For the pipeline, I moved to incremental loading. I kept a watermark and read only new and changed records, then deduplicated the batch by keeping the latest record per key. I merged into Silver with a date predicate, so Delta only touched the affected files instead of scanning the whole table. I updated the watermark as the last step, so a failed run could be rerun safely. This cut the pipeline time by about 30%.

For the reports, I first looked at the layout: many small files, and data not arranged around the columns reports filter on. I turned on optimized writes and auto compaction, ran OPTIMIZE, and Z-Ordered on the common filters such as company code and posting date. I also tuned the SQL used for validation and reporting in Azure SQL. I compared before and after on the same reports, and query latency dropped by 40% across more than 300 reports."

**Likely follow-ups:**
- *What about deletes?* A timestamp can't show a hard delete, so I use CDC or a periodic key comparison.
- *Late-arriving data?* Read with a small overlap window and MERGE on the key, so reading twice is safe.
- *Z-Order or partitioning?* Partition on a low-cardinality column like date, and Z-Order or cluster on high-cardinality filter columns.

---

# PART 3: Two ADF Failures and How I Solved Them

## ADF Failure 1: REST API ingestion fails midway (rate limits and timeouts)

**Situation:** The VoltGrid pipeline pulled EV charging data from a REST API page by page into ADLS and then Azure SQL.

**What failed:** The pipeline failed intermittently partway through, with HTTP 429 (too many requests) or timeouts. On a rerun, some pages were loaded twice or were missed.

**Step-by-step diagnosis:**
1. Open **ADF Monitor**, find the failed activity, and read the error (status code, message).
2. Check **activity run details**: which page number failed, and how long each call took.
3. See that failures happened under heavy load: calls were fired back to back, with no retry.
4. Check what the rerun did: the watermark had moved ahead of the data actually loaded, and page files were appended, so reruns created duplicates.

**Root cause:** No retry or wait for rate limits, and the load was not idempotent (watermark updated too early, append writes).

**Fix (step by step):**
1. Set **retry policy** on the Web/Copy activities: retry count 3-5, interval 30 s, and a sensible timeout.
2. Use **pagination rules** (or an Until loop) with a defined page size and an end condition, and a max request count to avoid infinite loops.
3. Add a short **Wait** between pages when the API has rate limits, and lower the parallelism.
4. **Land raw JSON per page** in ADLS (Bronze) with the run ID and page number in the file name, so a rerun **overwrites** the same file instead of duplicating.
5. **Update the watermark only after** the full load and validation succeed.
6. On failure: log to a control table, and send an **alert** with a Web activity.
7. After loading, **compare row counts** between the API total (if provided) and the loaded count.

**Pseudo code:**
```
Set page = 1 ; Set more = true
Until (more == false):
    Web: GET /charging?page=@{variables('page')}&size=500
         retry = 4, retryInterval = 30s, timeout = 2 min
    Copy/Sink: write bronze/ev/@{pipeline().RunId}/page_@{variables('page')}.json   # overwrite = idempotent
    Set more = @not(empty(activity('GetPage').output.next))
    Wait 2 sec                                    # rate-limit friendly
    Set page = page + 1
After Until success:
    Validate row counts -> Stored Proc: update watermark (LAST STEP)
On any failure:
    Stored Proc: log_error(RunId, message) -> Web: send_alert
```

**Result:** Runs became stable. Reruns were safe (no duplicates, no missing pages), and the team got an alert with the exact failing page.

**Spoken script:**
"On VoltGrid, we pulled charging data from a REST API. The pipeline sometimes failed midway with 429 or timeout errors, and the rerun gave us duplicate or missing pages. I looked in ADF Monitor and saw failures when we called the API too fast, with no retry. I also saw that the watermark was updated too early and page files were appended, which is why reruns went wrong.

I fixed it in three parts. For reliability: retry policy with an interval, a timeout, a defined page size, an end condition, and a short wait between pages. For safe reruns: each page was written to Bronze with the run ID and page number in the file name, so a rerun overwrote the same file, and the watermark was updated only as the last step after validation. For visibility: failures were logged in a control table and an alert was sent. After that, runs were stable and a rerun never produced duplicates."

---

## ADF Failure 2: Copy Activity fails because the flat-file schema changed

**Situation:** In FinOps Dataverse, ADF pipelines loaded flat files (CSV/XML) and Oracle data into ADLS using a config-driven framework.

**What failed:** One morning a source team added a new column (and changed a data type) in a file. The Copy Activity with a fixed column mapping failed, and because one file failed inside the loop, the batch did not complete for the other sources either.

**Step-by-step diagnosis:**
1. In **Monitor**, open the failed Copy activity and read the error: a column or type conversion problem.
2. Open the failed file and compare its header with the expected schema in the config table.
3. Confirm it was a **schema change** from the source (new column plus type change).
4. Check the impact: only one source was bad, but the whole run was marked failed.

**Root cause:** Hard-coded mapping with no schema check, and one bad file could stop the whole batch.

**Fix (step by step):**
1. **Land raw as-is** in Bronze (no strict mapping, or all columns as string), so the data is never lost.
2. Add a **Get Metadata** step (column count and structure), and compare to the expected schema in the config table.
3. **If Condition:** if the schema matches, continue. If it only adds columns, accept (additive) and log. If it is breaking (dropped or incompatible type), **move the file to a quarantine folder** and send an alert.
4. Put the per-file work in a **child pipeline** with a failure path that logs the error, so **one bad file doesn't fail the whole batch**.
5. In Databricks (Silver), cast types explicitly with a defined schema, and send rows that fail the cast to a quarantine table.
6. **Reprocess** the quarantined file after the contract is agreed with the source team.
7. Add the schema check to the standard framework, so every new source gets it.

**Pseudo code:**
```
ForEach(file in config)
  Execute Pipeline "ingest_one_file":
     Get Metadata(file): columnCount, structure
     If  columnCount == expected.columnCount AND structure matches:
         Copy -> bronze (raw)  -> Notebook(silver cast + validate)
     Else:
         Copy file -> /quarantine/<source>/<date>/
         Stored Proc: log(source, file, "SCHEMA_MISMATCH")
         Web: send_alert(...)
     # failure path inside the child: log error, pipeline ends Succeeded for this file
```
```python
# Silver: explicit schema + quarantine bad rows
casted = df.withColumn("amount", col("amount_raw").cast("decimal(18,2)"))
bad    = casted.filter(col("amount").isNull() & col("amount_raw").isNotNull())
good   = casted.subtract(bad)
bad.withColumn("reason", lit("cast failed: amount")).write.mode("append").saveAsTable("quarantine.gl")
```

**Result:** Schema changes no longer broke the whole batch. Good files kept loading, bad files were quarantined with an alert, and nothing was lost because Bronze kept the raw data.

**Spoken script:**
"In FinOps, one source team added a column and changed a data type in a file, and our Copy Activity with a fixed mapping failed. Because it was inside our loop, the batch was marked failed. I opened Monitor, read the error, then compared the file's header to the expected schema in our config table, and confirmed it was a schema change.

For the fix, I first made sure no data was lost, by landing files raw in Bronze. Then I added a schema check using Get Metadata for column count and structure against the config. If it matched, we continued. If it only added columns, we accepted and logged it. If it was breaking, the file went to a quarantine folder with an alert. I moved the per-file work into a child pipeline with a failure path, so one bad file no longer failed the whole batch. In Databricks, I cast types explicitly and sent bad rows to a quarantine table. After agreeing the change with the source team, we reprocessed the file. We added this check to the framework for all new sources."

---

# PART 4: Two Databricks Failures and How I Solved Them

## Databricks Failure 1: Job fails with "executor lost" / OutOfMemory on a skewed join

**Situation:** A Databricks Workflow task doing a large join in the Silver layer started failing, although the same code had worked earlier.

**What failed:** The stage was retried several times and the task failed with `ExecutorLostFailure` / `OutOfMemoryError` (exit code 137 in executor logs).

**Step-by-step diagnosis:**
1. Open the **job run** and see which task failed, and the error summary.
2. Open the **Spark UI** for that stage: one task ran far longer than the median, with large shuffle read and **spill to disk**.
3. Check **executor logs** and the **cluster event log**: OutOfMemory (not a spot node loss).
4. Check the join key distribution:
   `df.groupBy("key").count().orderBy(desc("count")).show()`
   A few keys (including a large number of null or default keys) held most of the rows.
5. Confirm the data had grown, so a hot key pushed one partition past executor memory.

**Root cause:** **Data skew** on the join key (hot and null keys), so a few tasks got too much data and ran out of memory.

**Fix (step by step):**
1. **Handle null/default keys separately:** filter them out of the join and process them on their own path.
2. Turn on **AQE skew join** so Spark splits oversized partitions.
3. **Broadcast** the smaller side if it fits.
4. For a very hot key, use **salting**.
5. Increase **shuffle partitions** (or let AQE manage), and **select only needed columns** to cut memory.
6. If still needed, use memory-optimized nodes (more memory per core).
7. Use **Repair run** to rerun only the failed task, and verify the result with counts.

**Pseudo code:**
```python
# diagnose
df.groupBy("key").count().orderBy(desc("count")).show(10)      # hot keys / nulls?

# 1) separate null/default keys
valid  = fact.filter(col("key").isNotNull() & (col("key") != "UNKNOWN"))
hot_nk = fact.filter(col("key").isNull() | (col("key") == "UNKNOWN"))

# 2) AQE
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")

# 3) broadcast if small
j1 = valid.select("key", "amount").join(broadcast(dim), "key")

# 4) salting for a very hot key (if needed)
SALT = 10
big   = valid.withColumn("salt", (rand() * SALT).cast("int"))
small = dim.crossJoin(spark.range(SALT).withColumnRenamed("id", "salt"))
j2    = big.join(small, ["key", "salt"])

result = j1.unionByName(hot_nk_processed)
# 7) Workflows -> Repair run (reruns only the failed task)
```

**Result:** The task ran successfully again, with even task times, and no spill or lost executors. Repair run avoided rerunning the tasks that had already succeeded.

**Spoken script:**
"A Silver join task in our Databricks workflow started failing with executor lost and out of memory errors, even though the code hadn't changed. I opened the Spark UI for the failed stage. One task ran much longer than the others, with a big shuffle read and spill. The executor log showed an OutOfMemoryError, not a spot node loss. I checked the key distribution and found a few hot keys and a large number of null keys.

So the root cause was skew. I handled null and default keys on a separate path, turned on AQE skew join, and broadcast the smaller table. For one very hot key I used salting. I also selected only the needed columns to reduce memory. Then I used Repair run to rerun just the failed task. The stage ran with even task times and no spill. To prevent it, I added a key distribution check to catch hot keys early."

---

## Databricks Failure 2: MERGE fails with "multiple source rows matched"

**Situation:** A daily incremental MERGE from Bronze into Silver, which had worked for weeks, suddenly failed.

**What failed:** The MERGE task failed with: *"Cannot perform Merge as multiple source rows matched and attempted to modify the same target row in the Delta table..."*

**Step-by-step diagnosis:**
1. Read the error in the job run: it points to the MERGE condition.
2. Check the incoming batch for duplicate keys:
   `src.groupBy("order_id").count().filter("count > 1")`
3. Find that the same key appeared **more than once in a single batch** (the source sent two updates for the same record in one day, or a file was delivered twice).
4. Confirm the target table wasn't changed (MERGE is atomic, so the failed run wrote nothing).

**Root cause:** The source batch had **duplicate keys**, and MERGE requires at most one source row per target row to update.

**Fix (step by step):**
1. **Deduplicate the batch** before MERGE: keep the latest record per key using `row_number()` ordered by `updated_at`, with ingestion time as a tie-breaker.
2. Make the MERGE **conditional** (`s.updated_at > t.updated_at`), so an older record never overwrites a newer one.
3. Add a **data quality check** before MERGE: assert the key is unique after dedupe, and fail with a clear message if not.
4. If duplicates look like an upstream bug (for example a repeated file), **tell the source owner**, and track it in the quarantine/log table.
5. **Repair run** to rerun the failed task. Because MERGE is idempotent, nothing is duplicated.

**Pseudo code:**
```python
# diagnose
src.groupBy("order_id").count().filter("count > 1").show()

# 1) dedupe: latest record per key
w = (Window.partitionBy("order_id")
           .orderBy(col("updated_at").desc(), col("ingest_ts").desc()))
latest = (src.withColumn("rn", row_number().over(w))
             .filter("rn = 1").drop("rn"))

# 3) uniqueness check before MERGE
dups = latest.groupBy("order_id").count().filter("count > 1").count()
assert dups == 0, "Duplicate keys remain after dedupe"

# 2) conditional, idempotent MERGE
latest.createOrReplaceTempView("latest")
spark.sql("""
  MERGE INTO silver.orders t USING latest s
  ON t.order_id = s.order_id
  WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
  WHEN NOT MATCHED THEN INSERT *""")
```

**Result:** The MERGE ran successfully and stayed stable. A rerun gave the same result, and duplicate-key problems from the source were caught early with a clear message.

**Spoken script:**
"Our daily Bronze to Silver MERGE failed one day with the error that multiple source rows matched the same target row. I first checked the batch for duplicate keys and found the same order ID twice, because the source had sent two updates for the same record, and since MERGE is atomic nothing had been written to the target.

The fix: I deduplicated the batch before the MERGE, keeping the latest record per key using row_number ordered by the update timestamp, with ingestion time as a tie-breaker. I made the MERGE conditional, so an older record can't overwrite a newer one. I added a uniqueness check before the MERGE, so if duplicates remain it fails with a clear message. And because the duplicates came from upstream, I informed the source owner. I used Repair run to rerun only the failed task, and because the MERGE is idempotent, there was no risk of duplicates."

---

# Quick Revision

| Area | Remember |
|---|---|
| ADF activities | Lookup, ForEach, Copy, Web, Set Variable, Get Metadata, If, Execute Pipeline, Databricks Notebook, Stored Proc |
| Config-driven | Lookup config, ForEach, Execute Pipeline, parameterized datasets |
| PySpark optimization | measure in Spark UI, read less, right-size partitions, repartition on join key, broadcast, AQE, compact files |
| ADF failure steps | Monitor, error, root cause, retry/wait, idempotent write, watermark last, alert |
| Databricks failure steps | job run, Spark UI, executor logs, root cause, fix, Repair run, prevent |
| Always finish with | the result in numbers: 4h to 58 min, 30%, 40%, 300+ reports, 50% onboarding |
