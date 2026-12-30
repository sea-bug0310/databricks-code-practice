## What is Auto Loader?

Exercise file: `exercises/elt/04_auto-loader.py`

**Auto Loader** is the Databricks tool that loads **new files** from a folder into a table. It remembers which files it has already read, so each run picks up only the new ones. In code it is the streaming format `cloudFiles`.

```python
(spark.readStream
    .format("cloudFiles")                                  # this means Auto Loader
    .option("cloudFiles.format", "json")                   # type of the source files
    .option("cloudFiles.schemaLocation", "<schema_folder>") # where the inferred schema is saved
    .load("<source_folder>")
  .writeStream
    .option("checkpointLocation", "<checkpoint_folder>")   # where progress is saved
    .trigger(availableNow=True)                            # load what is there, then stop
    .toTable("<catalog.schema.table>")
    .awaitTermination())                                   # wait until the load is done
```

Example: the folder has 5 files and I run it, so 5 files are loaded. Then 2 files arrive and I run it again, so only those 2 are loaded.

Why use it instead of `spark.read`: `spark.read` reads every file in the folder each time, so I would have to track the new ones myself.

### What are `schemaLocation` and `checkpointLocation`?

Two folder paths that I choose. Databricks fills them when the stream runs.

```python
.option("cloudFiles.schemaLocation", "/Volumes/db_code/auto_loader/checkpoints/ex1_schema")
.option("checkpointLocation",        "/Volumes/db_code/auto_loader/checkpoints/ex1")
```

- **Schema folder:** it reads my data and records the columns it found.
- **Checkpoint folder:** it records which files it found and how far the load got.

## What is `cloudFiles`? Where does the data have to be for Auto Loader?

**`cloudFiles`** is the name of Auto Loader in code. `.format("cloudFiles")` means "use Auto Loader". It is not the file type: that goes in `cloudFiles.format` (`json`, `csv`, `parquet`, ...). Options that start with `cloudFiles.` are Auto Loader settings.

The data has to be **files in a folder** that Databricks can reach:

| Place | Path looks like |
|-------|-----------------|
| Unity Catalog volume (used in the exercises) | `/Volumes/<catalog>/<schema>/<volume>/<folder>/` |
| AWS S3 | `s3://<bucket>/<folder>/` |
| Azure Data Lake Storage | `abfss://<container>@<account>.dfs.core.windows.net/<folder>/` |
| Google Cloud Storage | `gs://<bucket>/<folder>/` |

```python
.load("/Volumes/db_code/auto_loader/source_files/ex1_files/")   # a folder, not one file
```

Files on my laptop must be uploaded first, for example into a volume. Data in a database (such as MySQL) has to be exported to files, or loaded with another tool.

## Auto Loader Exercise 3: what is it asking? (schema evolution)

The source data gets a **new column** later, and the table must accept it.

| Folder | Rows | Columns |
|--------|------|---------|
| `ex3_files_batch1/` | 4 | `order_id`, `customer_id`, `amount`, `status`, `order_ts` |
| `ex3_files_batch2/` | 3 | the same five **+ `priority`** |

Goal: one table, `ex3_output`, with 7 rows. `priority` is NULL for the 4 old rows.

Steps:
1. Stream batch 1 into `ex3_output` (this creates the table).
2. Stream batch 2 into the **same table**.
3. Give each stream its **own** schema folder and checkpoint folder.

Two settings, one for each side:

```python
.option("cloudFiles.schemaEvolutionMode", "addNewColumns")  # on readStream: Auto Loader accepts new columns
.option("mergeSchema", "true")                              # on writeStream: the table may add new columns
```

## Is `writeStream` append only, with no overwrite?

**Append is the default**, but not the only mode. There is **no `overwrite` mode**.

| `outputMode` | What it does | Delta table |
|--------------|--------------|-------------|
| `append` (default) | adds only new rows | yes |
| `complete` | rewrites the whole result each batch, for **aggregations** only | yes |
| `update` | outputs only the changed rows | not directly, use `foreachBatch` + MERGE |

```python
.writeStream
  .outputMode("complete")     # for example, after df.groupBy("status").count()
```

`complete` is the closest to overwrite. To update existing rows, use `foreachBatch` with `MERGE INTO` (Exercise 6).

## What does `cloudFiles.schemaHints` do?

It tells Auto Loader the **type of specific columns**. It still works out all the other columns by itself.

```python
.option("cloudFiles.schemaHints", "amount DOUBLE")                         # one column
.option("cloudFiles.schemaHints", "amount DOUBLE, order_ts TIMESTAMP")     # several
```

| Column | Without the hint (JSON default) | With `amount DOUBLE` |
|--------|---------------------------------|----------------------|
| `amount` | string | double |
| `order_id` | string | string |

If a value does not fit the type (for example `"abc"` in `amount`), `amount` is NULL and the original value is kept in the `_rescued_data` column.

Hints vs full schema: a **hint** fixes only some columns; `.schema(...)` means I define **every** column myself. Used in Exercise 2.

## Can I use `StructType` to fix the types from the beginning?

**Yes.** Pass the whole schema with `.schema(...)`. Then Auto Loader does not guess anything, and `cloudFiles.schemaLocation` is not needed (the checkpoint still is).

```python
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

order_schema = StructType([
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("amount", DoubleType()),
    StructField("status", StringType()),
    StructField("order_ts", TimestampType()),
])

(spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("rescuedDataColumn", "_rescued_data")   # keep values that do not fit
    .schema(order_schema)
    .load("<source_folder>"))
```

The catch: a **new column** is not added to the table. Without `rescuedDataColumn`, new columns and wrong-type values are lost.

| | `.schema(StructType)` | `schemaHints` |
|--|----------------------|---------------|
| I define | every column | only some columns |
| New columns | not added | added (default mode) |
| Use when | the source is fixed and known | the source may change |

## Auto Loader Exercise 6: what is it asking? (Auto Loader + MERGE)

Load new files and **upsert** them: update orders that exist, insert orders that do not.

| Order | In target (3 rows) | In new files (4 rows) | Result |
|-------|--------------------|-----------------------|--------|
| ORD-601 | pending | shipped | updated |
| ORD-602 | pending | completed | updated |
| ORD-603 | pending | not there | unchanged |
| ORD-604 | not there | pending | inserted |
| ORD-605 | not there | pending | inserted |

`writeStream` cannot MERGE by itself, so `foreachBatch` hands each batch to my function as a normal DataFrame:

```python
def upsert(batch_df, batch_id):
    batch_df.createOrReplaceTempView("updates")    # give the batch a name for SQL
    batch_df.sparkSession.sql("MERGE INTO ... USING updates ...")

(df.writeStream
   .foreachBatch(upsert)                           # instead of .toTable()
   .option("checkpointLocation", "<checkpoint_folder>")
   .trigger(availableNow=True)
   .start()                                        # needed to start the stream
   .awaitTermination())
```

Also needed: `schemaHints` for `amount DOUBLE, order_ts TIMESTAMP`, so the types match the target.

## Do we use code like Exercise 6 in a declarative pipeline? If not, where?

**Usually no.** In a declarative pipeline I do not write the MERGE myself. I use **AUTO CDC**, and the pipeline does the upsert and the checkpoint for me.

```python
from pyspark import pipelines as dp

dp.create_streaming_table("orders")          # the target

dp.create_auto_cdc_flow(
    target="orders",
    source="orders_updates",                 # a streaming source defined in the pipeline
    keys=["order_id"],                       # like ON in MERGE
    sequence_by="order_ts",                  # which change is newer
    stored_as_scd_type=1,                    # 1 = overwrite old values, 2 = keep history
)
```

My apparel lab does this in `pipeline-labs/apparel-streaming/dlt/02B_silver.py`, with SCD type 2.

**Exercise 6 code is used in a normal notebook or script with Structured Streaming**, scheduled as a **Databricks Job**. It fits when:
- I am not using a declarative pipeline
- the MERGE needs custom logic (for example, add to a total instead of replacing it)
- one batch must be written to several places

A declarative pipeline also has a `foreachBatch` sink (`@dp.foreach_batch_sink`, Public Preview) for special cases.

## When do I use a declarative pipeline, and when a Databricks Job?

They do **different things**, and are often used together:

- **Declarative pipeline** = **how data is transformed**. I declare the tables; Databricks works out the order, checkpoints and retries.
- **Job** = **when and in what order tasks run** (schedule, dependencies, alerts). A task can be a notebook, SQL, a Python script, or a pipeline.

| I want to... | Use |
|--------------|-----|
| build Bronze → Silver → Gold tables | declarative pipeline |
| upsert or keep history (CDC, SCD 1/2) | declarative pipeline (AUTO CDC) |
| add data quality rules (expectations) | declarative pipeline |
| write custom logic (my own MERGE, call an API, send a file) | notebook or script in a Job |
| run something every day at 6am | Job |

Common setup:

```
Job (every day 6am)
  task 1: run the declarative pipeline
  task 2: notebook that exports a report   (runs after task 1)
```

## Ingestion pipeline vs ETL pipeline in Databricks?

- **Ingestion pipeline** (Lakeflow Connect) = **bring data in** from an outside system. I pick a ready-made connector and configure it, with no transformation code.
- **ETL pipeline** (declarative pipeline) = **transform data**. I write SQL or Python to build tables.

| | Ingestion pipeline | ETL pipeline |
|--|-------------------|--------------|
| Purpose | copy data into Databricks | clean, join, aggregate |
| I write code? | no, I configure | yes (SQL / Python) |
| Typical source | Salesforce, SQL Server, ... | files or tables |
| Result | raw (Bronze) tables | Bronze, Silver, Gold tables |

```
Salesforce --ingestion pipeline--> bronze --ETL pipeline--> silver --> gold
files      --ETL pipeline with Auto Loader--> bronze --> silver --> gold
```

For **files** in cloud storage, I can use Auto Loader inside an ETL pipeline.
