# Fintech monitoring pipeline lab

## Why give Auto Loader an explicit schema, and what is `_rescued_data`?

File: `pipeline-labs/fintech-monitoring/notebooks/01_Ingest_Transaction_Stream.py` (Exercise 1)

**Explicit schema** = I tell Auto Loader the column names and types (from `data_contract.md`) instead of letting it guess from the files. So `amount` stays `double`, even if the sender starts sending text.

The catch: a value that does not fit the schema would be lost. `amount` becomes NULL, and an extra field is ignored. When I provide the schema, Auto Loader does **not** add the rescued data column by itself, so I have to ask for it.

```python
(spark.readStream
  .format("cloudFiles")
  .option("cloudFiles.format", "json")
  .schema(txn_schema)                              # my types, no guessing
  .option("rescuedDataColumn", "_rescued_data")    # keep what does not fit
  .load(TRANSACTIONS_RAW_PATH))
```

| Incoming JSON | `amount` column | `_rescued_data` |
|---|---|---|
| `"amount": 25.5` | 25.5 | NULL |
| `"amount": "one hundred"` | NULL | contains `"one hundred"` |
| `"amount": 25.5` plus a new field `unexpected_nested` | 25.5 | contains the new field |

The column type never changes and new fields do not become new columns (no schema evolution).

Find the bad records:

```python
spark.read.table(TABLE_BRONZE_TRANSACTIONS).filter("_rescued_data IS NOT NULL")
```

**What goes into `_rescued_data`:** wrong data type, a field not in the schema, or a column name that differs only in upper/lower case. The rest of the row still loads normally. Broken JSON (for example a missing `}`) is a corrupt record, not rescued data.

## What is a watermark, and what does Exercise 2 do?

File: `pipeline-labs/fintech-monitoring/notebooks/01_Ingest_Transaction_Stream.py` (Exercise 2)

A **watermark** tells a stream how long to wait for late data, so it knows when it can forget old things.

`watermark = latest timestamp seen - delay`

It follows the time **inside the data** (`timestamp`), not the clock on the wall, and it moves forward between micro-batches.

```python
deduped_txns_df = (raw_txns_df
  .withWatermark("timestamp", "5 minutes")          # wait up to 5 minutes
  .dropDuplicatesWithinWatermark(["txn_id"]))       # keep one row per txn_id
```

The gateway sometimes resends a payment (a retry): same `txn_id`, `timestamp` 1 minute later.

| Arrives | Watermark after it | Result |
|---|---|---|
| T1 at 10:00 | 9:55 | kept, `T1` remembered |
| T1 retry at 10:01 | 9:56 | dropped as duplicate |
| T2 at 10:12 | 10:07 | kept, `T1` is now forgotten |
| T3 at 10:04 (very late) | 10:07 | can be dropped, older than the watermark |

- **Why not `dropDuplicates`**: it remembers every `txn_id` forever, so memory keeps growing.
- **Why only `txn_id`**: the retry has a different `timestamp`, so adding it to the key would miss the duplicate.
- **Trade-off**: a longer delay catches later data but uses more memory.

## Shouldn't Bronze keep all data? Why not remove duplicates in Silver?

Yes, the usual medallion rule is: **Bronze = raw and append-only**, Silver = cleaned and deduplicated. This lab removes retries early, which is a shortcut, not the standard.

| | Dedup in Bronze (this lab) | Dedup in Silver (usual) |
|---|---|---|
| Good | less data downstream, simple Silver | full history for audit, mistakes can be fixed from Bronze |
| Bad | retries are not recorded, a very late real payment can be dropped before it is saved | Bronze is bigger, Silver has to deduplicate |

For payments I would dedup in Silver:

```python
# Bronze: write raw_txns_df as it is (no dedup)

# Silver:
bronze_txns_stream = (spark.readStream
  .table(TABLE_BRONZE_TRANSACTIONS)
  .filter("_rescued_data IS NULL")
  .withWatermark("timestamp", "5 minutes")
  .dropDuplicatesWithinWatermark(["txn_id"]))
```

In the lab, keep the original code so the expected row counts match.

## Is watermark deduplication common for payment data?

Common as a first filter, but not enough alone for money. It is only guaranteed to catch duplicates that arrive within the watermark delay.

| Method | Catches late retries? | Cost |
|---|---|---|
| Watermark dedup | only reliably within the delay | low |
| Insert-only `MERGE` on `txn_id` | yes, however late | higher, checks the target table |

```python
def insert_new_txns(batch_df, batch_id):
    (DeltaTable.forName(batch_df.sparkSession, TABLE_SILVER_TRANSACTIONS).alias("t")
      .merge(batch_df.dropDuplicates(["txn_id"]).alias("s"), "t.txn_id = s.txn_id")
      .whenNotMatchedInsertAll()
      .execute())

(bronze_txns_stream.writeStream
  .foreachBatch(insert_new_txns)
  .option("checkpointLocation", CHECKPOINT_PATH + "/silver_txns")
  .trigger(availableNow=True)
  .start())
```

The target table must exist before the first run.

## `schemaLocation` vs `checkpointLocation`: where do checkpoints go?

They store different things.

| Option | Where it is set | What it remembers |
|---|---|---|
| `cloudFiles.schemaLocation` | Auto Loader **read** | the schema (inferred and changes to it) |
| `checkpointLocation` | streaming **write** | progress: which files or rows are done, plus state such as seen `txn_id`s |

A checkpoint is **not** only for the first layer. **Every streaming write needs its own**, in Bronze, Silver and Gold:

```
raw files  -> Bronze   checkpoint: /bronze_txns
Bronze     -> Silver   checkpoint: /silver_txns
```

- Never share one checkpoint between two streams.
- Deleting a checkpoint makes the stream start over, which can append duplicates.
- With `.schema(txn_schema)` given, `schemaLocation` is not really needed.
- In declarative pipelines (apparel lab), Databricks manages checkpoints for me.

**What `schemaLocation` normally does** (when I do not give a schema): it is the folder where Auto Loader saves the schema it inferred.

```python
(spark.readStream
  .format("cloudFiles")
  .option("cloudFiles.format", "json")
  .option("cloudFiles.schemaLocation", CHECKPOINT_PATH + "/schema_bronze")   # no .schema()
  .load(TRANSACTIONS_RAW_PATH))
```

1. First run: looks at a sample of the files, guesses the columns, saves them.
2. Later runs: reuses the saved schema instead of guessing again.
3. A new column appears: by default the stream stops with an error and saves the new column. After a restart it runs with the updated schema.

## What does `trigger(availableNow=True)` do?

File: `pipeline-labs/fintech-monitoring/notebooks/01_Ingest_Transaction_Stream.py` (Exercise 3)

It processes **all data that is waiting right now**, then **stops the stream**. It works like a batch job, but the checkpoint remembers what is done, so the next run only picks up new data.

| Trigger | Behaviour | Use for |
|---|---|---|
| `availableNow=True` | process what is there, then stop | scheduled jobs (cheaper) |
| `processingTime="1 minute"` | run every minute, never stops | near real time |
| none | next batch as soon as the last one ends, never stops | lowest latency in micro-batch mode |

The write starts in the background, so wait before reading the table:

```python
query = (deduped_txns_df.writeStream
  .option("checkpointLocation", CHECKPOINT_PATH + "/bronze_txns")
  .trigger(availableNow=True)
  .table(TABLE_BRONZE_TRANSACTIONS))

query.awaitTermination()   # block until it has finished
```

## How do the triggers behave at 500K payments a day?

About 6 transactions per second. This is **not** 6 per file: the gateway decides how many records go in a file (for example one file every 10 seconds = about 60 records). A trigger reads whatever files are waiting.

| Option | What happens | Delay | Cost |
|---|---|---|---|
| `availableNow=True`, hourly job | about 21,000 rows per run, then stops | up to about 1 hour | low |
| `processingTime="1 minute"` | always on, about 350 rows per batch | about 1 minute | compute always running |
| `processingTime="10 seconds"` or no trigger | always on, smaller batches | seconds | compute always running |
| Real-time mode | records handled as they arrive, for sources like Kafka, not files | under a second | highest |

- The trigger controls **how often** the stream runs. The **watermark** can add more delay: in notebook 03, `append` mode writes a window only after the watermark passes its end (10-minute window + 10-minute watermark).
- Serverless compute (Free Edition) only supports `availableNow`, not `processingTime`.

**Does the choice depend on the number of files and records?** Mainly it depends on **how fresh the results must be**. File and record counts decide whether the stream can **keep up**.

- Rule: a batch must finish faster than new data arrives, or the delay keeps growing.
- Many tiny files are slower than fewer bigger files with the same records (each file has to be listed and opened).
- `cloudFiles.maxFilesPerTrigger` (default 1000) limits how many files go into one micro-batch.

## In a stream-static join, what does "without restarting the stream" mean? What restarts a stream?

File: `pipeline-labs/fintech-monitoring/notebooks/02_Enrich_With_Dimensions.py`

If the static side is a **Delta table**, every micro-batch reads its latest version. So after a `MERGE` into the merchants table, the next batch sees the new merchants. I do not have to stop and start the stream.

```python
merchants_df = spark.read.table(TABLE_SILVER_MERCHANTS)         # static, Delta
enriched = txns_stream.join(merchants_df, "merchant_id", "left")
```

- Rows already written are **not** updated. Fixing old "Unknown Merchant" rows needs a backfill.
- This notebook joins the CSV export, so the merchants added by the `MERGE` are not seen.

A stream restarts when:

- someone stops and starts it (for example to deploy new code)
- it fails and the job retries it
- the cluster or compute restarts
- Auto Loader finds a new column (stops, then needs a restart)
- with `availableNow`, every scheduled run is a fresh start

On restart it continues from the checkpoint.

## What does the backfill `MERGE` for "Unknown Merchant" rows look like?

Silver rows written before the merchant was known keep "Unknown Merchant". The backfill takes the details from the refreshed `merchants` table and updates only those rows.

```python
from delta.tables import DeltaTable

(DeltaTable.forName(spark, TABLE_SILVER_TRANSACTIONS).alias("t")
  .merge(spark.read.table(TABLE_SILVER_MERCHANTS).alias("m"),
         "t.merchant_id = m.merchant_id AND t.merchant_name = 'Unknown Merchant'")
  .whenMatchedUpdate(set={
      "merchant_name": "m.merchant_name",
      "merchant_country": "m.merchant_country",
      "category_code": "m.category_code",
      "merchant_risk_score": "m.merchant_risk_score",
  })
  .execute())
```

- No insert clause: a merchant with no transactions must not create a row.
- Many transactions can match one merchant. That is fine; only two *source* rows matching one target row is an error.
- Safe to run twice: the second time nothing is "Unknown Merchant" for those ids.
- Careful: an `UPDATE` on Silver breaks a stream that reads Silver (on its next run), unless it uses `skipChangeCommits`, which ignores the updated rows.
