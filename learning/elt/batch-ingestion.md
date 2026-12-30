## Batch ingestion vs Auto Loader: is the only difference the file location?

**No. Location is not the difference**: both can read volumes and cloud storage (S3, ADLS, GCS). The difference is **whether it remembers which files were already loaded**.

| | `spark.read` | `COPY INTO` (SQL) | Auto Loader |
|--|-------------|-------------------|-------------|
| Run it again | reads **all** files again | loads only new files | loads only new files |
| Remembers files in | nowhere | the target Delta table | the checkpoint |
| Kind | batch | batch | streaming |
| Best for | one-time or full reload | new files now and then, up to thousands | many files (millions), changing schema |

```python
df = spark.read.format("csv").option("header", "true").load(path)    # all files, every time
```

```sql
COPY INTO my_table FROM '<folder>' FILEFORMAT = CSV                  -- only new files
FORMAT_OPTIONS ('header' = 'true')
```

Auto Loader with `trigger(availableNow=True)` runs like a batch job: it loads the new files, then stops.

## When to use `COPY INTO` vs Auto Loader?

Both load **only new files**. Choose by **how many files** and **how much the columns change**.

`COPY INTO` is **idempotent**: it tracks which files have already been loaded and skips them on re-run.

| Situation | Use |
|-----------|-----|
| Thousands of files over time | `COPY INTO` |
| Millions of files or more | Auto Loader |
| Columns change often | Auto Loader |
| Simple load written in SQL | `COPY INTO` |
| Reload a few chosen files | `COPY INTO` |
| Data keeps arriving, near real time | Auto Loader |

```sql
-- reload one file that was already loaded
COPY INTO my_table FROM '<folder>' FILEFORMAT = CSV
FILES = ('file1.csv')
FORMAT_OPTIONS ('header' = 'true')
COPY_OPTIONS ('force' = 'true')      -- load again (this can create duplicate rows)
```

If unsure, Databricks recommends **Auto Loader** for new pipelines.
