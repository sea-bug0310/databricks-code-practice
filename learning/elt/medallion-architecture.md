## Medallion: hand-written `MERGE` or declarative pipeline?

**Medallion** (Bronze → Silver → Gold) is the **design**. Both ways can build it.

| Choose a **declarative pipeline** when | Choose **notebooks + `MERGE` in a Job** when |
|----------------------------------------|----------------------------------------------|
| the pipeline is new and standard | there is existing notebook code to keep |
| upsert or history is by key and order (AUTO CDC) | the `MERGE` has custom logic |
| I want order, checkpoints and retries handled for me | I want to control every step |
| I want data quality rules (expectations) | one step writes to several places or calls an API |

Custom logic example, which AUTO CDC does not fit because it **adds** instead of replacing:

```sql
WHEN MATCHED THEN UPDATE SET target.total = target.total + source.amount
```

(For plain totals, a pipeline can use a **materialized view** instead.)

Rule of thumb: start with a **declarative pipeline**, and write the `MERGE` myself only when it cannot express what I need.

### A `MERGE` that adds instead of replacing

Table: total spent per customer. CUST-1 has 100, and a new order of 30 arrives.

| Way | Result for CUST-1 |
|-----|-------------------|
| replace (AUTO CDC, `UPDATE SET *`) | 30 (wrong: the old 100 is gone) |
| add (my own `MERGE`) | 130 |

```sql
MERGE INTO customer_totals AS target
USING (SELECT customer_id, SUM(amount) AS amount
       FROM new_orders GROUP BY customer_id) AS source   -- one row per customer
ON target.customer_id = source.customer_id
WHEN MATCHED THEN UPDATE SET target.total = target.total + source.amount
WHEN NOT MATCHED THEN INSERT (customer_id, total) VALUES (source.customer_id, source.amount)
```

AUTO CDC treats an incoming row as the **new version** of a record, not as an amount to add.

Careful: adding is **not idempotent**. If the same orders are merged twice, the total becomes 160.
