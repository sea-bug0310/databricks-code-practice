# Apparel store pipeline lab

## What does `create_auto_cdc_flow` do?

File: `pipeline-labs/apparel-streaming/dlt/02B_silver.py` (Task 9)

It reads a stream of changes and applies them to a target table for me, so I don't have to write the `MERGE` myself. CDC = Change Data Capture. Here it builds an **SCD Type 2** table: old versions are kept as history.

```python
dp.create_streaming_table(SILVER_CUSTOMERS)   # the target must be declared first

dp.create_auto_cdc_flow(
    target=SILVER_CUSTOMERS,                  # table to write to
    source=CUSTOMERS_CLEANED_STREAM,          # stream of incoming changes
    keys=["customer_id"],                     # which rows are the same customer
    sequence_by=F.col("last_update_time"),    # order of changes, handles late data
    ignore_null_updates=True,                 # NULL does not overwrite a stored value
    track_history_column_list=['name', 'email', 'address', 'phone_number', 'gender'],
    except_column_list=["last_update_time", "ingest_timestamp", "source_file_path"],
    stored_as_scd_type=2                      # keep history
)
```

- A change in a **tracked** column closes the old row and adds a new one.
- A change in any **other** column (`loyalty_points`, `age`, `join_date`) updates the current row in place.
- `except_column_list` columns are not stored in the target. `last_update_time` can still be used for ordering.
- The table gets `__START_AT` and `__END_AT` columns. The current version has `__END_AT IS NULL`.

### Example

Incoming changes for one customer:

| last_update_time | address | phone_number | loyalty_points |
|---|---|---|---|
| Jan 1 | Hanoi | 0901 | 10 |
| Feb 1 | Hanoi | 0901 | 50 |
| Mar 1 | Hue | NULL | 50 |

Result in the target:

| address | phone_number | loyalty_points | __START_AT | __END_AT |
|---|---|---|---|---|
| Hanoi | 0901 | 50 | Jan 1 | Mar 1 |
| Hue | 0901 | 50 | Mar 1 | NULL |

- Feb 1: only points changed, so no new version.
- Mar 1: address changed, so a new version. The NULL phone keeps `0901`.

Get current rows only:

```sql
SELECT * FROM 02_silver.silver_customers WHERE __END_AT IS NULL;
```

## Why is the code written as `def bronze_sales(): return ...`?

File: `pipeline-labs/apparel-streaming/dlt/01_bronze.py` (Task 1)

This is a **declarative** pipeline: I describe what a table should contain, and Databricks does the running and writing. The function is that description.

```python
@dp.table(name=BRONZE_SALES, comment="Raw sales data")            # register this as a table
@dp.expect_or_fail("valid_transaction_id", "transaction_id is not null")  # data quality rule
def bronze_sales():
    return spark.readStream.format("delta").load(RAW_SALES_PATH)  # shortened
```

- The function **returns a DataFrame** (the query). It does not write anything.
- I never call `bronze_sales()`. `@dp.table` registers it, and the pipeline calls it.
- The pipeline reads all these definitions, works out which table depends on which, and runs them in that order.
- It also manages the streaming write and checkpoints.
- The table name comes from `name=`. Without `name=`, the function name is used.
- Don't put `writeStream`, `saveAsTable`, `count()` or `collect()` inside the function.

Without a pipeline, I would write this myself (simplified):

```python
(spark.readStream.format("delta").load(RAW_SALES_PATH)
    .writeStream
    .option("checkpointLocation", "<checkpoint path>")
    .trigger(availableNow=True)
    .toTable(BRONZE_SALES))
```

## Why `@dp` in `02A_silver.py` but only `dp` in `02B_silver.py`?

- **`@dp.something`** is a **decorator**. It sits on top of a function I write and registers that function's result with the pipeline.
- **`dp.something(...)`** is a **normal function call**. There is no function of mine under it; I only pass settings.

```python
# 02A: I write the transformation, so there is a function to decorate
@dp.temporary_view(name=CUSTOMERS_CLEANED_STREAM)
def customers_cleaned_stream():
    return ...   # my cleaning logic

# 02B: Databricks does the SCD2 logic, so there is nothing for me to write
dp.create_streaming_table(SILVER_CUSTOMERS)   # create an empty target table
dp.create_auto_cdc_flow(target=SILVER_CUSTOMERS, source=CUSTOMERS_CLEANED_STREAM, ...)
```

- The two files connect: `02A` creates `customers_cleaned_stream`, and `02B` reads it as `source`.
- Rule of thumb: own query logic, use `@dp...` with `def`. Built-in behaviour configured by arguments, use `dp...()`.

### What `@` really does

`@` is plain Python, not Databricks. It hands the function below to the thing after `@`. These two do the same:

```python
@dp.table(name="sales")
def my_sales():
    return ...
```

```python
def my_sales():
    return ...

my_sales = dp.table(name="sales")(my_sales)   # hand my function to dp
```

### Can I swap them?

No. Each `dp` command is built for one way of use.

| With `@`, above a `def` | Without `@`, on its own |
|---|---|
| `dp.table` | `dp.create_streaming_table` |
| `dp.materialized_view` | `dp.create_auto_cdc_flow` |
| `dp.temporary_view` | |
| `dp.expect...` | |

- Forget the `@` on `dp.table(name=...)`: the function is never handed over, so the table is missing from the pipeline.
- Add `@` to `dp.create_auto_cdc_flow(...)`: Python errors, because there is nothing to hand a function to.

## How does the apparel streaming pipeline work, and how could it be improved?

### The goal

A 5-store clothing chain wants three reports: daily sales per store, product performance and customer spend.

### The flow

```
4 landing folders (sales, customers, products, stores), written by data_generator.py
        |
BRONZE  4 streaming tables: cast types, add ingest_timestamp + source_file_path
        |
SILVER  4 cleaned views: data quality rules
        |-- sales ----------------> silver_sales_transactions    (quantity > 0)
        |                      \--> silver_returns_transactions  (quantity < 0)
        |-- customers/products/stores --> 3 SCD2 tables --> 3 "current" views
        |
GOLD    denormalized_sales_facts = sales + current customer, product, store names
        |-- gold_daily_sales_by_store
        |-- gold_product_performance
        |-- gold_customer_lifetime_value
```

| Layer | Question it answers | File |
|---|---|---|
| Bronze | What did the source send? | `01_bronze.py` |
| Silver | What can I trust, and how did it change over time? | `02A` to `02D` |
| Gold | What does the business want to see? | `03_gold.py` |

### Design choices worth remembering

- **Fail in bronze, drop or warn in silver.** A missing ID stops the update. A bad value is removed, or kept and counted.
- **Sales are facts, the other three are dimensions.** Sales are only added. Customers, products and stores change, so they keep history (SCD2).
- **Streaming table vs materialized view.** Streaming tables process each new row once. The gold totals are materialized views, so their results include all the data so far.
- **Stream-static join** in `denormalized_sales_facts`: new sales are joined to the dimensions as they are at that moment. Old rows are not updated later.

### Improvements, most important first

These go beyond the lab's requirements (`data_contract.md`), so finish the lab first. They also change the "Check your work" numbers.

**1. Gold revenue ignores returns.**
`total_revenue` sums sales only, so it is higher than what the shop kept.
Fix: add up `returned_amount` per store and day, then show gross, returns and net. Use a full outer join, so a day with only returns is not lost.

**2. Names can stay NULL for good.**
If a sale is processed before its customer or product arrives, the joined name is NULL and is never filled in.
Fix: keep only IDs in the fact table and join names in the materialized views (the three gold totals already do), or make the fact a materialized view.

**3. Bad rows disappear.**
`expect_or_drop` counts them, but they are not in any silver table. A row with `quantity = 0` lands in neither sales nor returns, with no warning.
Fix: a quarantine table that keeps rejected rows with the reason, so they can be checked and replayed.

**4. A bad price removes the whole product.**
A new product with a price typed in cents is dropped, so its sales have no name or category.
Fix: keep the product and set only the bad price to NULL. For a price change, `ignore_null_updates=True` then keeps the old price.

**5. "Cleaned" views barely clean.**
`M`, `F`, `open`, `CARD` and age 142 are only warned about and reach silver.
Fix: standardize them in the views, for example `M` to `Male` and `open` to `Open`. Keep the warn rules to catch new unknown values.

**6. Nothing removes duplicate sales.**
If the source sends a transaction twice, revenue is counted twice. The 10-minute watermark is set but nothing uses it yet.

```python
.withWatermark("event_time", "10 minutes")
.dropDuplicatesWithinWatermark(["transaction_id"])
```

This only catches duplicates that arrive close together. Adding it to a running pipeline needs a full refresh.

**7. History is stored but gold does not use it.**
Gold shows current names and categories. If the business asks "who managed the store on the day of the sale?", join on the time range:

```python
(sales.store_id == stores.store_id)
& (sales.event_time >= stores["__START_AT"])
& (stores["__END_AT"].isNull() | (sales.event_time < stores["__END_AT"]))
```

A sale dated just before a new store's first record would not match, so decide how to handle that.

**8. Before using it for real**
- Store money as `DECIMAL(10,2)`, not `double`.
- Schedule it with a Lakeflow Job and alert on failures and on rising dropped rows.
- Use separate dev and prod catalogs instead of the fixed `apparel_store`.

## In gold, what are the alternatives to a materialized view?

The lab uses `spark.read.table` + `@dp.materialized_view`: the result is always the same as recalculating from all the facts. On serverless compute, Databricks may refresh it incrementally (process only what changed) without any change to my code.

| Option | How it works | Good when | Catch |
|---|---|---|---|
| Materialized view (the lab) | batch read, results saved | totals must be correct, including late data | can be costly if it has to fully recalculate a big table |
| Streaming table + watermark | `readStream`, keeps running totals per time window | huge data, totals per day or hour | a window appears only after it closes; too-late data is dropped |
| `foreachBatch` + `MERGE` | I update the totals myself for each batch of new rows | I need fresh totals and custom update logic | more code; distinct counts are hard to update |
| Normal SQL view | nothing saved, calculated on every query | small data | every query pays the full cost |

Streaming version of daily sales:

```python
@dp.table(name="03_gold.daily_sales_stream")
def daily_sales_stream():
    return (
        spark.readStream.table(GOLD_DENORMALIZED_SALES_FACTS)
        .withWatermark("event_time", "10 minutes")           # how long to wait for late sales
        .groupBy(F.window("event_time", "1 day"), "store_id")
        .agg(F.sum("total_amount").alias("total_revenue"))
    )
```

- Today's total does not show until the day is over (plus the 10 minutes).
- Exact `countDistinct` is not supported on a stream, so `unique_customers` would need `approx_count_distinct`.
- Customer lifetime value has no time window, so it fits a materialized view much better.

**For this lab the materialized view is the right choice.**

### The catch, explained

**Streaming table: it waits before showing a day.**
It only writes a day's total once it believes no more sales for that day will arrive.

- During Dec 30: nothing is shown for Dec 30.
- Sales after 00:10 on Dec 31 arrive: the Dec 30 total appears.
- A Dec 30 sale that turns up after that is ignored.

**`foreachBatch` + `MERGE`: I do the updating myself.**

- A stream delivers new rows in small groups (batches).
- `foreachBatch` means "run my function on each batch".
- `MERGE` means "update the row if it exists, otherwise insert it".

```
saved total:   store 1 = 100
new batch:     store 1 sold 30, store 2 sold 50
after MERGE:   store 1 = 130 (updated), store 2 = 50 (inserted)
```

A normal notebook version (not a pipeline file). The `daily_sales` table must already exist:

```python
def upsert_daily_sales(batch_df, batch_id):
    new_totals = batch_df.groupBy("sale_date", "store_id").agg(
        F.sum("total_amount").alias("total_revenue"))
    new_totals.createOrReplaceTempView("new_totals")
    batch_df.sparkSession.sql("""
        MERGE INTO apparel_store.`03_gold`.daily_sales AS t
        USING new_totals AS s
        ON t.sale_date = s.sale_date AND t.store_id = s.store_id
        WHEN MATCHED THEN UPDATE SET t.total_revenue = t.total_revenue + s.total_revenue
        WHEN NOT MATCHED THEN INSERT *
    """)

(spark.readStream.table("apparel_store.`03_gold`.denormalized_sales_facts")
    .writeStream
    .foreachBatch(upsert_daily_sales)
    .option("checkpointLocation", "<checkpoint path>")
    .trigger(availableNow=True)
    .start())
```

The catches:

- If a batch is run again after a failure, its sales can be added twice. I have to prevent that myself.
- Unique customers can't just be added. If the saved count is 2 and Anna buys again, the number 2 doesn't say whether Anna is already in it.

Practice: `exercises/streaming/05_foreachbatch-patterns.py`

## Why are the gold totals materialized views and not tables? View vs materialized view

A materialized view **is** stored like a table. The difference is who keeps it up to date and how.

- **Streaming table** (`@dp.table`): reads each new row once and normally adds to what is there. Good for loading sales.
- **Materialized view** (`@dp.materialized_view`): holds the result of a query. On each pipeline update, Databricks makes it match the source again. Good for totals, because old totals have to change.

| | View | Materialized view |
|---|---|---|
| What is stored | only the query | the query and its result |
| When it is calculated | every time someone reads it | when it is refreshed (here: each pipeline update) |
| Reading it | slower for big queries | fast |
| Freshness | always current | as of the last refresh |
| In this lab | `*_cleaned_stream`, `*_current` | the three `gold_*` totals |

Example: store 1 has a total of 100 and a new sale of 30 arrives.

- View: nothing to update. The next reader recalculates and gets 130.
- Materialized view: shows 100 until the next refresh, then 130.

The lab's views are **temporary** (`@dp.temporary_view`): they exist only inside the pipeline, so I can't query them in Catalog Explorer.

**Why materialized view for gold:** dashboards read the totals many times, so calculate once and save the result.

### Why not a normal Delta table?

In Databricks, streaming tables and materialized views also store their data as Delta. **Delta is the storage format.** The difference is who writes the data.

| | Who writes it | How it stays up to date |
|---|---|---|
| Normal Delta table | my code (`write`, `INSERT`, `MERGE`) | I write and schedule that |
| Streaming table | the pipeline | new rows are processed on each update |
| Materialized view | the pipeline | the query result is refreshed on each update |

A normal Delta table for daily sales, in a notebook outside the pipeline:

```python
(spark.read.table("apparel_store.`03_gold`.denormalized_sales_facts")
    .groupBy("sale_date", "store_id")
    .agg(F.sum("total_amount").alias("total_revenue"))
    .write.mode("overwrite")
    .saveAsTable("apparel_store.`03_gold`.daily_sales_manual"))
```

This works, but:

- I must schedule it to run after the pipeline.
- As written, it recalculates everything every time.
- The pipeline graph does not show it.

A materialized view does the same job with less to manage. A normal table makes sense when I need to control the writes myself, for example updating or deleting single rows.

### Normal Delta table vs streaming table: can't I just schedule the refresh?

Yes. A normal Delta table can be refreshed by a scheduled Lakeflow Job. A streaming table also needs its pipeline to run (on a schedule, by hand, or in continuous mode).

So the difference is **remembering what was already processed**.

Bronze has 6,000 rows and 500 new ones arrive:

| Scheduled job | What happens | Rows in the table |
|---|---|---|
| Normal table, `mode("overwrite")` | reads all 6,500 again | 6,500, but more work each time |
| Normal table, `mode("append")` with a batch read | adds all 6,500 again | 12,500, duplicates |
| Streaming table | reads only the 500 new | 6,500 |

A normal Delta table can also read only new rows, if I write the streaming code and keep a checkpoint:

```python
(spark.readStream.table("apparel_store.`01_bronze`.bronze_sales")
    .writeStream
    .option("checkpointLocation", "<checkpoint path>")   # remembers what was processed
    .trigger(availableNow=True)                          # process new rows, then stop
    .toTable("apparel_store.`02_silver`.sales_manual"))
```

With a streaming table, the pipeline manages the checkpoint, the run order and the data quality rules for me.

## Can I declare a normal Delta table in the gold layer of the pipeline?

Not the usual way. A pipeline mainly declares streaming tables, materialized views and views.

- I **cannot** call `write`, `saveAsTable` or `toTable` inside a pipeline function. The function must **return** a DataFrame.
- There is a newer option, `dp.create_table()` (**Beta**, Unity Catalog pipelines). It creates a managed Delta table that is filled with `@dp.append_flow`.

`create_table()` only **appends**. That doesn't suit daily totals: store 1 is 100, then 30 more is sold, and I'd get a second row instead of 130. So gold totals stay materialized views.

Docs: https://docs.databricks.com/aws/en/ldp/developer/python-ref

### But we already use `@dp.table`, isn't that a normal table?

No. In a pipeline, `@dp.table` makes a **streaming table**. The name is just short.

| Code | What it makes |
|---|---|
| `@dp.table` + `spark.readStream` | streaming table (all bronze tables, `silver_sales_transactions`, `denormalized_sales_facts`) |
| `@dp.materialized_view` + `spark.read` | materialized view (the three gold totals) |

So gold already has one `@dp.table`: `denormalized_sales_facts`. It only adds new sales, which suits a streaming table. Totals have to change, so they are materialized views.

By "normal table" I meant one that my own code writes with `saveAsTable`, `INSERT` or `MERGE`.

## A declarative pipeline has streaming tables, materialized views and temporary views. Why not a "normal table"? Is there such a thing in Databricks?

**"Normal table" is not an official Databricks term.** The official terms are:

- **Managed table:** Databricks looks after the files. Dropping the table removes the data.
- **External table:** the files are in a storage location I choose. Dropping the table keeps the files.

Both are usually Delta. By "normal table" I mean a table **my own code writes**, with `write`, `INSERT` or `MERGE`. Streaming tables and materialized views are also managed tables underneath.

**Why it is not one of the three types:** in a declarative pipeline I say what the result should be, and the pipeline does the writing. So each type comes with a rule:

| Type | The pipeline's rule |
|---|---|
| Streaming table | process the new rows |
| Materialized view | make the result match the query |
| Temporary view | don't save it |

A normal table has no such rule. My code decides what to add, change or delete, and when.

One exception: `dp.create_table()` (Beta) declares a managed table in a pipeline, but it can only be appended to.

## Can I push this repo to Databricks?

Not directly. I push to **GitHub** (my fork), and Databricks pulls from there.

```
my computer --git push--> my fork on GitHub --pull--> Git folder in Databricks
```

1. On my computer: `git add <files>`, `git commit -m "..."`, `git push`.
2. In Databricks, first time only: **Workspace** > home folder > **Create** > **Git folder**, then paste my fork's URL.
3. Later: open the Git folder's Git dialog and **Pull**.

`learning/` is not in `.gitignore`, so `git add .` would include my notes. My fork is public.

## This pipeline has no tests?

There are no automated code tests in the lab. It has two other checks:

| Check | What it checks | Limit |
|---|---|---|
| Expectations (`@dp.expect...`) | the **data**, while the pipeline runs | does not tell me if my logic is wrong |
| "Check your work" queries in `ProjectPlan.md` | the **results**, after a run | I run and compare them by hand |

Expectations are data quality rules, not tests. If I filtered `quantity > 1` instead of `> 0`, every expectation would still pass.

**How to add a unit test:** move the logic into a normal function, then test it with a few made-up rows.

```python
# transformations.py (not added as pipeline source code)
def only_sales(df):
    return df.filter(F.col("quantity") > 0)

# pipeline file
def silver_sales_transactions():
    return only_sales(spark.readStream.table(SALES_CLEANED_STREAM))

# test_transformations.py
def test_only_sales_keeps_positive_quantity(spark):   # spark: a pytest fixture I provide
    df = spark.createDataFrame([(1, 2), (2, -1), (3, 0)], ["transaction_id", "quantity"])
    assert [r.transaction_id for r in only_sales(df).collect()] == [1]
```

Worth testing: the sales/returns split, the returns columns, the NULL manager becoming `Unknown`, and the gold totals.

The pipeline editor also has a **Dry run**, which finds errors in the code and table dependencies without processing data.

## How do I "test as you go"?

"Run a pipeline update" means click **Run pipeline**. My code is already complete, so to test layer by layer I add the source files one at a time.

1. **Run after each file:** add `01_bronze.py`, run, check. Then add `02A_silver.py`, run, and so on.
2. **Check your work:** copy the queries for that file from `ProjectPlan.md` into the **SQL Editor** and compare with the expected values. After `02A` there is nothing to query, only check that the run succeeds.
3. **Data quality and lineage:** in the pipeline graph, click a table and open **Data quality** to see how many rows passed or failed each rule. The lines in the graph are the lineage.
4. **See increments:**
   - Note `SELECT COUNT(*) FROM apparel_store.`01_bronze`.bronze_sales`
   - Run the generator until it has printed `Sales stream: Ingested 500 new transactions.` twice, then stop it.
   - Click **Run pipeline** (not a full refresh).
   - Count again: about 1,000 more rows, and the run shows only those as written.

## What is "Check your work" for?

To confirm the data is **correct**. A successful run only means the code ran, not that the results are right.

| Layer | Example check | What it proves |
|---|---|---|
| Bronze | about 5% of sales have a negative quantity | data loaded with the expected content |
| SCD2 | every customer has exactly one current row | history works |
| Facts | `negative_discounts` = 0 | bad rows were dropped |
| Gold | daily revenue total = fact table revenue total | no sales lost or counted twice in the totals |

### Watching increments with the generator still running

1. Tab 1: open `dlt/data_generator.py`, click **Run**, leave it running.
2. Tab 2: open the pipeline, click **Run pipeline**.
3. SQL Editor: count the rows in `bronze_sales` and write the number down.
4. Wait 1–2 minutes. Count again: **same number**, because new files are only in the landing folder.
5. Click **Run pipeline** again and count: the number is higher, by 500 for each batch that landed in between.

Stop the generator when done.

## Does the data generator empty the tables every time it runs?

No. It **appends** to the landing tables (`mode("append")`), so old data stays.

On restart it:
- loads the latest record for each customer, product and store, and keeps changing those
- continues `transaction_id` from the highest existing one
- skips the 30-day history backfill if sales already exist

To start over, run the reset cells under **Reset the lab** in `environment_maintenance.ipynb`. They drop the pipeline's tables and delete the generator's files. After that, run the generator again, then the pipeline with a **full refresh**.

## Why did the table grow more than the generator log shows?

The count grows by everything that landed **since the last pipeline run**, not only by the last generator run. Rows from an earlier run that the pipeline had not read yet are included.

To see every write to the sales landing table, with its time and row count (`numOutputRows` in `operationMetrics`):

```sql
DESCRIBE HISTORY delta.`/Volumes/apparel_store/00_landing/streaming/sales`;
```

- About 500 rows every 30 seconds = live batches.
- One large write of about 6,000 = the first-run history backfill.
- Writes still appearing after I stopped, or much closer than 30 seconds apart = another copy of the generator is running.

## Why does the apparel pipeline not use a hand-written `MERGE`?

It does the same job, but `create_auto_cdc_flow` writes the `MERGE` for me. A declarative pipeline manages its own tables, so I declare **what** I want instead of running `MERGE` on them.

| In the hand-written code | In AUTO CDC |
|--------------------------|-------------|
| `ON target.order_id = source.order_id` | `keys=["order_id"]` |
| `ROW_NUMBER() ... WHERE rn = 1` (dedup) | handled, using `keys` + `sequence_by` |
| `source.updated_at > target.updated_at` | `sequence_by="updated_at"` |
| `WHEN MATCHED` / `WHEN NOT MATCHED` | built in |

```python
dp.create_streaming_table("silver_orders")
dp.create_auto_cdc_flow(
    target="silver_orders",
    source="orders_stream",        # a streaming source
    keys=["order_id"],
    sequence_by="updated_at",
    stored_as_scd_type=1,          # keep only the latest, like the MERGE
)
```

- Apparel **customers, products, stores**: AUTO CDC with SCD type 2 (keeps history).
- Apparel **sales**: new events are only appended, so no upsert is needed.

Use the hand-written `MERGE` in a notebook or Job, outside a declarative pipeline.
