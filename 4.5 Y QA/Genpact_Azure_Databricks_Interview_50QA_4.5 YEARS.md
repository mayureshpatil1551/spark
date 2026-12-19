# Azure Databricks Interview Prep: 50 Expected Questions
Role: Azure Databricks Engineer (Genpact) | Based on your resume and the job description

Format for every question: **Short answer**, then **Detailed answer** (about 30-45 seconds spoken), then pseudo code where it helps.

---

## Fix these on your resume BEFORE the interview

1. **"Mendelian architecture"** in the VoltGrid project is a typo. It should be **Medallion architecture**. Interviewers will notice this.
2. **Experience claim**: the summary says "5+ years" and your timeline starts Jul 2020. Be ready to explain the timeline consistently (internship, PySpark role, Azure role).
3. **JD keywords you do NOT list**: Photon, Lakeflow Jobs, Terraform, Azure DevOps, Scala, MLflow, Power BI/Fabric/Synapse, Entra ID (only in VoltGrid). Either study them (answers are below) or be honest that you are conceptually strong and hands-on in the rest.
4. **Certification gap**: the JD asks for DP-203 or Databricks Professional. You hold the Associate. Answer in Q49.
5. Only claim Unity Catalog and Delta Live Tables as hands-on if you can describe a real usage.

---

# SECTION A: Introduction and Resume

### Q1. Tell me about yourself.
**Short:** Azure data engineer at Cognizant, building Medallion Lakehouses with PySpark, Databricks, ADF and Delta/Iceberg for pharma and finance clients.

**Detailed:** "I'm a data engineer at Cognizant. I started on the e-Clinical Data Platform, a pharma MDM project where I built PySpark and Iceberg pipelines on S3, processing 10M+ records a day. Then I moved to FinOps Dataverse, where I architected a Medallion Lakehouse on Azure Databricks and migrated 26+ TB of SAP financial data to ADLS Gen2. My core stack is PySpark, Databricks, ADF and Delta Lake, and I'm Databricks Associate certified. I'm looking for a role with more ownership of platform design, governance and performance."

### Q2. Walk me through your FinOps Dataverse architecture.
**Short:** Oracle and flat files land in ADLS via ADF, flow through Bronze, Silver and Gold Delta layers in Databricks, and are served via Azure SQL and reports.

**Detailed:** "Sources are Oracle and flat files. A config-driven ADF framework copies them raw into the Bronze layer in ADLS Gen2. Databricks PySpark notebooks clean, deduplicate and apply business rules to build Silver. Gold holds curated, report-ready tables. We load curated data into Azure SQL Database and Delta tables, and finance teams consume 300+ reports from there. Pipelines are scheduled and monitored, and we have validation checks between layers."

```
ADF: Oracle/Files -> ADLS Bronze (raw, append-only)
Databricks: Bronze -> Silver (clean, dedup, conform) -> Gold (aggregates)
Gold -> Azure SQL / Delta -> Reports
```

### Q3. What was the biggest challenge in the 26 TB migration?
**Short:** Moving volume reliably while proving the data matched the source.

**Detailed:** "The main challenges were throughput and trust. For throughput, we partitioned the extracts and loaded in parallel batches through ADF. For trust, we built reconciliation: row counts, sum checks on key financial columns, and hash comparison on samples, per table and per partition. Failures were isolated and re-run per partition instead of restarting everything. That gave the finance team confidence to sign off."

### Q4. How did you validate the migrated data?
**Short:** Row counts, column aggregates and checksum comparisons between source and target.

**Detailed:** "I validate at three levels. Level one is row counts per table and partition. Level two is aggregates, such as sum, min and max on amount and date columns. Level three is hash comparison, where I compute a row hash on both sides and compare. Mismatches go to an audit table with the table name, partition and counts, so we can investigate quickly."

```python
src = spark.read.jdbc(...).groupBy("period").agg(count("*").alias("c"), sum("amt").alias("s"))
tgt = spark.table("silver.fin").groupBy("period").agg(count("*").alias("c"), sum("amt").alias("s"))
diff = src.exceptAll(tgt).union(tgt.exceptAll(src))
```

### Q5. How does your configuration-driven ingestion framework work?
**Short:** One generic ADF pipeline driven by a metadata table, so onboarding a new source is a config row, not new code.

**Detailed:** "We keep a control table with source, object name, load type, watermark column, target path and so on. A Lookup activity reads it, a ForEach loops over the rows, and a parameterized Copy activity does the load, with the linked service chosen by the source type. Adding a source means inserting a config row. That cut onboarding time by 50%."

```
Lookup(config) -> ForEach(row) -> Copy(source=@item().src, sink=@item().path, query=@item().sql)
```

### Q6. How did you implement incremental loading?
**Short:** Watermark-based: pull only rows changed since the last successful run, then MERGE.

**Detailed:** "We store the last successful watermark, either a modified timestamp or an ID, in a control table. Each run extracts rows greater than the watermark and lands them in Bronze. Then a Delta MERGE upserts into Silver. The watermark is updated only after the load succeeds, so a failure is safely re-runnable. That reduced runtime by 30%."

```python
wm = get_watermark(table)
df = read_source(f"WHERE updated_at > '{wm}'")
silver.alias("t").merge(df.alias("s"), "t.id = s.id") \
  .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
set_watermark(table, df.agg(max("updated_at")).first()[0])
```

### Q7. How exactly did you reduce pipeline time by 30%?
**Short:** Moved from full reloads to incremental processing, so only changed data was processed.

**Detailed:** "Earlier pipelines reloaded entire tables every run. I introduced watermark-based incremental extraction and merged only the delta into Silver and Gold. I also pruned partitions in the reads. Less data moved and less data shuffled, which gave the 30% improvement. I measured it from run history before and after."

---

# SECTION B: Performance and Spark Core

### Q8. Explain Z-Ordering, clustering and compaction. How did you get 40% faster queries?
**Short:** Compaction fixes small files, Z-Ordering co-locates data on filter columns, enabling data skipping.

**Detailed:** "Report queries were scanning too many small files. I ran OPTIMIZE to compact files, and Z-ORDER on the most common filter columns, like company code and posting date. Delta stores min/max stats per file, so co-located data lets queries skip most files. Combined with partitioning on a low-cardinality column, query latency dropped about 40%."

```sql
OPTIMIZE gold.fin_ledger ZORDER BY (company_code, posting_date);
VACUUM gold.fin_ledger RETAIN 168 HOURS;
```

### Q9. What is the small file problem and how do you fix it?
**Short:** Too many tiny files slow reads and overload metadata. Fix with OPTIMIZE, auto-compaction and right-sized writes.

**Detailed:** "Frequent incremental writes create many small files, and each file adds listing and task overhead. I fix it with OPTIMIZE, with auto optimize and optimized writes on the table, and by controlling the number of output partitions with repartition before writing. I also avoid over-partitioning, because partition columns with high cardinality make it worse."

### Q10. How do you handle data skew?
**Short:** Salting, broadcast joins, AQE skew join handling, or isolating hot keys.

**Detailed:** "I find skew in the Spark UI: one task running far longer than the others. If one side is small, I broadcast it. Otherwise I enable AQE skew join, or salt the hot key by adding a random suffix on the big side and exploding the small side. For extreme keys I process them separately and union the results."

```python
big = big.withColumn("salt", (rand()*10).cast("int"))
small = small.withColumn("salt", explode(array([lit(i) for i in range(10)])))
big.join(small, ["key","salt"])
```

### Q11. Broadcast join vs sort-merge join?
**Short:** Broadcast sends a small table to every executor, with no shuffle. Sort-merge shuffles and sorts both sides.

**Detailed:** "Broadcast join is best when one side fits in executor memory, roughly under a couple of hundred MB. It avoids shuffling the big table. Sort-merge is the default for two large tables and needs a shuffle plus sort. I use broadcast hints on dimension tables, and I check the physical plan with explain to confirm the strategy."

```python
fact.join(broadcast(dim), "dim_id")
```

### Q12. Repartition vs coalesce?
**Short:** Repartition does a full shuffle and can increase or decrease partitions. Coalesce only reduces, without a full shuffle.

**Detailed:** "I use repartition when I need even distribution or to partition by a key before a join or write. I use coalesce at the end to reduce output files cheaply. Coalesce can leave uneven partitions, so for balance I prefer repartition."

### Q13. How do you reduce a pipeline from 4 hours to 58 minutes (your eCDP result)?
**Short:** I fixed partitioning: right partition columns, partition pruning, and balanced task sizes.

**Detailed:** "The pipeline had skewed, oversized partitions and was reading far more data than needed. I repartitioned on a better key, aligned the table partitioning with the filter columns so Spark pruned partitions, and set shuffle partitions to match the data volume. Tasks became balanced and the shuffle shrank. Runtime dropped from 4 hours to 58 minutes."

### Q14. Explain Spark architecture, lazy evaluation and the DAG.
**Short:** Driver plans, executors run tasks. Transformations are lazy; actions trigger a DAG split into stages at shuffles.

**Detailed:** "The driver builds a logical plan, Catalyst optimizes it, and it becomes a physical plan. Transformations are lazy, and nothing runs until an action like write or count. The DAG is split into stages at shuffle boundaries, and each stage runs tasks per partition on executors. Understanding this helps me spot expensive shuffles in the Spark UI."

### Q15. What is Adaptive Query Execution (AQE)?
**Short:** Spark re-optimizes at runtime using real statistics.

**Detailed:** "AQE can coalesce small shuffle partitions, switch a sort-merge join to a broadcast join when runtime sizes allow, and split skewed partitions. It is on by default in recent Databricks runtimes. It reduces manual tuning, though I still verify with the Spark UI."

### Q16. cache vs persist, and when do you use them?
**Short:** cache is persist with the default storage level. Use it for data reused multiple times.

**Detailed:** "If a DataFrame feeds several downstream actions, I cache it so it isn't recomputed. persist lets me choose a level such as MEMORY_AND_DISK. I always unpersist when done. I don't cache data used once, because it wastes memory."

### Q17. What is Photon and when does it help?
**Short:** Databricks' native vectorized C++ engine that speeds up SQL and DataFrame workloads.

**Detailed:** "Photon replaces parts of Spark's JVM execution with a vectorized engine. It gives big gains on scans, joins, aggregations and Delta writes, especially SQL-heavy ETL. It costs more per DBU, so I enable it when the speedup lowers total cost, and I benchmark a representative job. It doesn't help Python UDF-heavy code much."
*(Be honest if you haven't used it hands-on: explain you understand it and would benchmark it.)*

### Q18. How do you size clusters and choose scaling?
**Short:** Match cluster type to workload, use autoscaling, and use job clusters for production.

**Detailed:** "Production pipelines run on job clusters, which spin up per run and terminate, so they cost less than all-purpose clusters. I pick node types by workload: memory-optimized for wide joins, compute-optimized for CPU-heavy work. Autoscaling handles variable load, with a sensible min and max. I use spot instances for non-critical workers, and I tune based on Spark UI metrics like spill and GC time."

---

# SECTION C: Delta Lake, Iceberg and Lakehouse

### Q19. Explain the Medallion architecture.
**Short:** Bronze is raw, Silver is cleaned and conformed, Gold is business-ready.

**Detailed:** "Bronze keeps raw data as ingested, append-only, so we can always replay. Silver applies cleansing, deduplication, schema enforcement and standardization. Gold holds aggregates and business-level models for reporting. It improves quality progressively and gives lineage and reprocessing at every layer."

### Q20. How does Delta Lake provide ACID transactions?
**Short:** Through the transaction log (_delta_log) with optimistic concurrency control.

**Detailed:** "Every write adds a JSON commit to the _delta_log, with periodic checkpoints. Readers see a consistent snapshot of the table at a version. Writers use optimistic concurrency: if two writers conflict, one fails and retries. This gives atomic commits, isolation, and also time travel."

### Q21. Delta vs Apache Iceberg? You used both.
**Short:** Both are open table formats with ACID. Delta is best-integrated with Databricks; Iceberg is engine-neutral with hidden partitioning.

**Detailed:** "At eCDP we chose Iceberg on S3 because it works across engines like Spark and Snowflake, and it has hidden partitioning and strong schema and partition evolution. On Azure Databricks, I use Delta because of tight integration with Photon, Unity Catalog and features like liquid clustering. The concepts are similar: metadata layer, snapshots, and ACID."

### Q22. How do you implement SCD Type 2 with Delta?
**Short:** MERGE that closes the old row and inserts a new current row.

**Detailed:** "I hash the tracked attributes. In a MERGE, if the key matches and the hash differs, I set the old row's is_current to false and end_date to now. I then insert the new version with is_current true. The usual trick is a staged union so one MERGE does both."

```python
staged = updates.alias("u").join(target, "key").where("t.hash <> u.hash") \
         .select(lit(None).alias("merge_key"), "u.*") \
         .union(updates.select(col("key").alias("merge_key"), "*"))
target.merge(staged, "t.key = s.merge_key AND t.is_current")
  .whenMatchedUpdate(set={"is_current":"false","end_dt":"now()"})
  .whenNotMatchedInsert(...)
```

### Q23. How do you deduplicate records in PySpark?
**Short:** Window function with row_number over the key, ordered by the latest timestamp.

**Detailed:** "For true duplicates, dropDuplicates works. For keeping the latest version, I use row_number partitioned by the business key and ordered by updated_at descending, then keep row 1. This is deterministic and handles late-arriving updates."

```python
w = Window.partitionBy("id").orderBy(col("updated_at").desc())
df.withColumn("rn", row_number().over(w)).filter("rn=1").drop("rn")
```

### Q24. Time travel, schema evolution and schema enforcement in Delta?
**Short:** Time travel reads old versions, enforcement rejects bad schemas, evolution allows controlled changes.

**Detailed:** "Time travel lets me query by version or timestamp for audits and rollbacks, using RESTORE. Schema enforcement blocks writes that don't match the table schema. For intentional changes I use mergeSchema or autoMerge to evolve the schema. In Bronze I'm flexible, and in Silver and Gold I enforce strictly."

```sql
SELECT * FROM t VERSION AS OF 12;
RESTORE TABLE t TO VERSION AS OF 12;
```

### Q25. What is VACUUM and what are its risks?
**Short:** It removes old unreferenced files. It limits time travel beyond the retention period.

**Detailed:** "VACUUM deletes data files no longer referenced by the table and older than the retention threshold, 7 days by default. If you vacuum too aggressively, you lose time travel and can break long-running readers. I schedule it with the default or longer retention."

### Q26. What is Auto Loader and when do you use it?
**Short:** Incremental file ingestion from cloud storage using file notification or directory listing.

**Detailed:** "Auto Loader (cloudFiles) discovers new files incrementally and tracks them in a checkpoint, so you don't reprocess. It supports schema inference and evolution. It's ideal for landing files into Bronze at scale, and it can run triggered (availableNow) or continuously."

```python
spark.readStream.format("cloudFiles").option("cloudFiles.format","csv") \
  .load(path).writeStream.option("checkpointLocation",cp).trigger(availableNow=True).toTable("bronze.x")
```

### Q27. What is Delta Live Tables / Lakeflow Declarative Pipelines?
**Short:** A declarative framework where you define tables and expectations, and Databricks manages orchestration and quality.

**Detailed:** "You declare tables as queries, and the engine handles dependencies, retries, and incremental processing. Expectations let you drop, warn or fail on bad rows, giving built-in data quality. It simplifies Bronze to Gold pipelines compared with hand-built notebook orchestration."

---

# SECTION D: ADF, Orchestration and Integration

### Q28. Explain the ADF components you used.
**Short:** Linked services, datasets, Copy, Web, Lookup, ForEach, variables and Azure Integration Runtime.

**Detailed:** "Linked services hold connections, datasets describe the data shape, and activities do the work. Copy moves data, Web calls REST APIs, Lookup reads config, and ForEach iterates. Integration runtime provides compute: Azure IR for cloud, self-hosted IR for on-prem sources like Oracle behind a firewall."

### Q29. How did you ingest from REST APIs with pagination and incremental loads?
**Short:** Loop with a Web or Copy activity, follow the next-page token, and filter by the last-modified watermark.

**Detailed:** "In VoltGrid, I passed a 'since' parameter from the stored watermark, so the API returned only new records. I handled pagination with an Until loop that reads the next-page token or offset from each response, until no more pages. Raw JSON lands in Bronze, and the watermark updates at the end. Credentials come from Key Vault."

```
Until (nextPage is empty):
    resp = WebActivity(url + ?since=wm&page=p)
    CopyToBronze(resp); p = nextPage(resp)
```

### Q30. How do you handle failures, retries and alerts in ADF?
**Short:** Activity retries, failure paths, logging to an audit table, and alerts through Azure Monitor.

**Detailed:** "I set retry counts and intervals on transient-prone activities. I add failure branches that log the error to an audit table and send alerts via Logic Apps or Azure Monitor. Pipelines are idempotent, so a re-run doesn't duplicate data. I monitor through the Monitor tab and set alert rules on failed runs."

### Q31. ADF vs Databricks Workflows (Lakeflow Jobs): when to use which?
**Short:** ADF for cross-system orchestration and movement; Lakeflow Jobs for Databricks-native task orchestration.

**Detailed:** "ADF is great for connectors, copy and cross-service orchestration. Lakeflow Jobs orchestrates notebooks, SQL, DLT and wheels with task dependencies, repair runs, and cheaper job clusters. Many teams call Databricks from ADF, but if most logic is in Databricks, Lakeflow Jobs reduces moving parts and gives richer run-level observability."

```
Job: ingest_task -> silver_task -> gold_task (depends_on chain)
Schedule: cron; Retries: 2; Alerts: on_failure -> email
```

### Q32. How do you secure credentials in your pipelines?
**Short:** Key Vault secrets, Service Principal / managed identity, no hardcoded secrets.

**Detailed:** "Secrets are stored in Azure Key Vault. ADF linked services reference Key Vault, and Databricks uses a Key Vault-backed secret scope. Access uses a service principal or managed identity registered in Microsoft Entra ID, with least-privilege RBAC. Nothing sensitive sits in notebooks or code."

```python
pwd = dbutils.secrets.get(scope="kv-scope", key="sql-pwd")
```

### Q33. How do you load Delta data into Azure SQL Database?
**Short:** Spark JDBC write, with batch size tuning and staging tables.

**Detailed:** "I write the curated DataFrame via JDBC with a tuned batchsize and numPartitions for parallelism. To keep it safe, I load into a staging table and then swap or MERGE into the final table, so reports never see partial data."

```python
df.write.format("jdbc").option("url",u).option("dbtable","stg.fin").option("batchsize",10000).mode("overwrite").save()
```

### Q34. How would you sync data with Power BI, Fabric or Synapse?
**Short:** Expose Gold tables via SQL warehouse or Azure SQL for Power BI, and use OneLake shortcuts or external tables for Fabric and Synapse.

**Detailed:** "For Power BI, I connect to a Databricks SQL warehouse over DirectQuery or import mode, using Gold tables. For Fabric, I can use OneLake shortcuts to the ADLS Delta tables so there's no data copy. For Synapse, serverless SQL can query the Delta files directly. I keep Gold models denormalized and well-partitioned for BI performance."

---

# SECTION E: Governance and Security

### Q35. Explain Unity Catalog.
**Short:** Central governance for data and AI assets with a three-level namespace, fine-grained access, lineage and auditing.

**Detailed:** "Unity Catalog has a metastore, with catalog, schema and table or volume under it. Permissions are granted with SQL GRANT to users and groups. It captures column-level lineage and audit logs automatically, supports row filters and column masks, and governs across workspaces. External locations and storage credentials control access to ADLS."

```sql
GRANT SELECT ON TABLE prod.finance.gold_ledger TO `finance-analysts`;
```

### Q36. How does Microsoft Entra ID integrate with Databricks governance?
**Short:** Entra ID is the identity source: users and groups sync to Databricks, and access is granted to groups.

**Detailed:** "Users and groups are provisioned from Entra ID through SCIM or account-level sync. Single sign-on uses Entra ID. In Unity Catalog I grant privileges to Entra groups, not individuals, so access follows team membership. Service principals handle automation, and conditional access policies add protection."

### Q37. How do you implement data lineage and auditing?
**Short:** Unity Catalog lineage plus audit and system tables, along with my own pipeline audit logs.

**Detailed:** "Unity Catalog captures table and column lineage automatically from queries and notebooks. System tables expose audit events, so we can see who accessed what. On top of that, my pipelines write run-level audit records with source, row counts and status, which supports compliance in regulated pharma and finance settings."

### Q38. How do you handle PII and sensitive data?
**Short:** Mask or tokenize, restrict with column masks and row filters, and encrypt.

**Detailed:** "I classify sensitive columns, then apply column masks so only authorized groups see raw values, and row filters for region-based access. Data is encrypted at rest and in transit. I keep PII out of logs, and use least privilege through Unity Catalog groups."

---

# SECTION F: DevOps

### Q39. How would you manage Databricks infrastructure with Terraform?
**Short:** Declare workspaces, clusters, jobs, catalogs and permissions as code using the Databricks and AzureRM providers.

**Detailed:** "I'd define resources in Terraform: the workspace, storage accounts, Unity Catalog metastore, catalogs, clusters, jobs and grants. State is stored remotely in Azure Storage with locking. Changes go through pull requests and a pipeline that runs plan and then apply per environment with variables. That gives reproducibility and drift detection."

```hcl
resource "databricks_job" "daily" {
  name = "daily_etl"
  task { task_key = "silver"  notebook_task { notebook_path = "/Repos/etl/silver" } }
}
```
*(If you haven't used Terraform, say so, and describe your learning plan and how you'd approach it.)*

### Q40. Describe a CI/CD pipeline for Databricks using Azure DevOps.
**Short:** Git branch, PR validation with tests, build artifact, then deploy to dev, test and prod with approvals.

**Detailed:** "Developers work in feature branches. A PR triggers a pipeline that runs linting and unit tests with pytest on PySpark code. On merge to main, the pipeline packages the code, and deploys notebooks, jobs and configs using Databricks Asset Bundles or the CLI to dev, then test, then prod with manual approval gates. Secrets come from Key Vault-linked variable groups."

```yaml
stages: [Test, DeployDev, DeployProd]
Test: pytest tests/
Deploy: databricks bundle deploy -t $(env)
```

### Q41. How do you unit-test PySpark code?
**Short:** Small local SparkSession with pytest, testing transformations as pure functions.

**Detailed:** "I structure transformations as functions that take and return DataFrames. In pytest, I create a small SparkSession fixture, build tiny input DataFrames, and assert on the output with expected data. I test edge cases like nulls, duplicates and schema. These run in the PR pipeline."

```python
def test_dedup(spark):
    df = spark.createDataFrame([(1,"a"),(1,"a")],["id","v"])
    assert dedup(df).count() == 1
```

### Q42. Git workflow and environment promotion?
**Short:** Feature branches, PRs with review, main as the source of truth, and promotion across environments.

**Detailed:** "We use feature branches, PR reviews and merge to main. Databricks Repos is linked to Git, so code is versioned. Configs differ per environment through parameters, never in code. Promotion goes dev, then test, then prod through the pipeline, and hotfixes use a short-lived branch."

---

# SECTION G: Data Quality, SQL, Coding

### Q43. How do you build a data quality framework?
**Short:** Rule-based checks at each layer, quarantine for bad records, and metrics logged for monitoring.

**Detailed:** "At Silver I run checks: null keys, duplicates, range and referential checks, and schema validation. Bad rows go to a quarantine table with a reason code, instead of failing the whole load. Counts and failure rates are logged per run, with alerts on thresholds. In DLT I'd use expectations."

```python
bad  = df.filter(col("id").isNull() | (col("amt") < 0))
good = df.subtract(bad)
bad.withColumn("reason","invalid").write.mode("append").saveAsTable("quarantine.x")
```

### Q44. SQL: get the latest record per customer and the second-highest salary.
**Short:** Use window functions: row_number for latest, dense_rank for Nth.

**Detailed:** "For the latest record per key, row_number partitioned by key ordered by date descending, filter 1. For the second-highest salary, dense_rank over salary descending and filter 2, which handles ties correctly."

```sql
SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY cust ORDER BY dt DESC) rn FROM t) WHERE rn=1;
SELECT salary FROM (SELECT salary, DENSE_RANK() OVER (ORDER BY salary DESC) r FROM emp) WHERE r=2;
```

### Q45. PySpark: read nested JSON and flatten it.
**Short:** Provide an explicit schema, then select nested fields and explode arrays.

**Detailed:** "I define a StructType schema instead of inferring, for speed and safety. Struct fields are accessed with dot notation, and arrays are exploded into rows. I use explode_outer to keep records with empty arrays."

```python
df = spark.read.schema(schema).json(path)
flat = df.select("id","user.name", explode_outer("orders").alias("o")).select("id","name","o.*")
```

---

# SECTION H: AI/ML and Behavioral

### Q46. What is MLflow and how does it fit into MLOps on Databricks?
**Short:** MLflow tracks experiments, packages and registers models, and serves them.

**Detailed:** "MLflow Tracking logs parameters, metrics and artifacts per run. The Model Registry, integrated with Unity Catalog, versions models and manages stages or aliases. As a data engineer, my role is reliable feature pipelines: clean Gold or feature tables that data scientists train on, plus scheduled batch scoring jobs."

```python
with mlflow.start_run():
    mlflow.log_param("depth", 5); mlflow.log_metric("auc", 0.91)
    mlflow.sklearn.log_model(model, "model")
```

### Q47. How can generative AI workloads be integrated within Databricks?
**Short:** Using Foundation Model APIs, vector search for RAG, and model serving, fed by governed Delta data.

**Detailed:** "Documents are ingested into Delta, chunked, embedded and stored in Vector Search. A RAG app retrieves relevant chunks and calls a hosted foundation model through Model Serving. Unity Catalog governs the data and model access. My contribution as a data engineer is the ingestion, chunking pipeline and quality of the source data."

### Q48. Describe a time you resolved a critical production failure.
**Short:** Use the STAR format: identify the root cause quickly, fix, then prevent recurrence.

**Detailed:** "A pipeline failed overnight due to an upstream schema change. I checked the logs and found a new column breaking the schema enforcement. I applied a hotfix with controlled schema evolution, re-ran only the failed partitions, and informed stakeholders. Afterward I added schema drift checks and alerts so it's detected before the load."
*(Replace with your own real incident.)*

### Q49. The JD asks for DP-203 or Databricks Professional. You hold the Associate. How do you address it?
**Short:** Be honest, and show the equivalent hands-on experience plus a concrete plan.

**Detailed:** "I hold the Databricks Associate, and my project work covers most of the Professional topics, such as performance tuning, Delta, ADF orchestration and governance. I'm actively preparing for the Professional exam, and I can commit to a timeline, for example within the first few months. I'd rather show you real delivery than just a certificate."
*(Only promise a timeline you will keep.)*

### Q50. Why Genpact, why are you leaving, and where do you see yourself in 3 years?
**Short:** Growth in AI-driven, enterprise-scale Databricks work; looking for broader platform ownership.

**Detailed:** "I've delivered strong results on two large platforms at Cognizant, and I'm ready for broader scope: governance, Terraform and CI/CD, and AI workloads on Databricks. Genpact's AI-first focus and enterprise clients match that. In three years I see myself as a senior engineer or lead architecting Lakehouse platforms, mentoring juniors and contributing to AI-ready data foundations."

---

## Quick revision checklist (last 30 minutes)
- Medallion, Delta log, ACID, MERGE, OPTIMIZE, Z-ORDER, VACUUM
- Skew, broadcast, AQE, repartition vs coalesce, small files
- ADF: config-driven pipeline, watermark, retries, Key Vault
- Unity Catalog hierarchy, GRANT, lineage, Entra groups
- Terraform plan/apply, Azure DevOps stages, Asset Bundles
- Know your numbers cold: 26+ TB, 20+ TB, 10M+ records/day, 4h to 58 min, 30%, 40%, 50%, 99.9%
