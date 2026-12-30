## What are the complex data types in Spark SQL?

Types that hold **more than one value** in a single column. There are three.

| Type | What it holds | Example value | Get a value |
|------|---------------|---------------|-------------|
| `ARRAY` | a list of values of one type | `["red", "blue"]` | `tags[0]` |
| `STRUCT` | named fields, can be different types | `{name: "An", age: 30}` | `user.name` |
| `MAP` | key-value pairs, keys not fixed | `{"size": "M", "fit": "slim"}` | `attrs['size']` |

```sql
SELECT
  array('red', 'blue')                  AS tags,
  named_struct('name', 'An', 'age', 30) AS user,
  map('size', 'M', 'fit', 'slim')       AS attrs;
```

`explode` turns one row with a list into one row per item:

```sql
SELECT explode(array('red', 'blue')) AS tag;   -- 2 rows: red, blue
```

They can be nested, for example an `ARRAY` of `STRUCT` (the items in one order).

## `explode`, `explode_outer`, `from_json`, `collect_list`, `transform`, flattening nested JSON

| Function | What it does | Rows |
|----------|--------------|------|
| `explode(arr)` | one row per item; **drops** rows where the array is empty or NULL | more |
| `explode_outer(arr)` | same, but **keeps** those rows with NULL | more |
| `collect_list(col)` | gathers values from many rows into one array (keeps duplicates) | fewer |
| `transform(arr, x -> ...)` | changes each item inside the array | same |
| `from_json(str, schema)` | turns a JSON **string** into a struct | same |

```sql
-- order 1 has ['a','b'], order 2 has []
SELECT order_id, explode(items)       FROM t;   -- (1,a) (1,b)
SELECT order_id, explode_outer(items) FROM t;   -- (1,a) (1,b) (2,NULL)

SELECT order_id, collect_list(item) FROM lines GROUP BY order_id;   -- opposite of explode
SELECT transform(array(10, 20), x -> x * 2);                        -- [20, 40]
SELECT from_json('{"name":"An","age":30}', 'name STRING, age INT');  -- struct
```

**Flattening nested JSON** = turning nested data into normal columns:

```
{"order_id": 1, "customer": {"name": "An"}, "items": [{"sku": "A", "qty": 2}, {"sku": "B", "qty": 1}]}
```

```sql
SELECT order_id,
       customer.name AS customer_name,     -- STRUCT: use a dot
       item.sku,
       item.qty
FROM (SELECT order_id, customer, explode(items) AS item FROM orders);   -- ARRAY: explode
```

Result: `(1, An, A, 2)` and `(1, An, B, 1)`.

## What about `MAP`?

A `MAP` holds **key-value pairs**. The keys can differ from row to row, unlike a `STRUCT`, where the fields are fixed.

```
row 1: {"size": "M", "fit": "slim"}
row 2: {"color": "red"}
```

```sql
SELECT attrs['size'] FROM products;                     -- get one value, NULL if the key is missing
SELECT map_keys(attrs), map_values(attrs) FROM products;
SELECT id, explode(attrs) FROM products;                -- one row per pair, columns: key, value
SELECT transform_values(attrs, (k, v) -> upper(v)) FROM products;   -- change each value
SELECT from_json('{"size":"M"}', 'MAP<STRING, STRING>');            -- JSON string to map
```

| | `STRUCT` | `MAP` |
|--|----------|-------|
| Keys | fixed, known in advance | can be anything |
| Value types | each field has its own type | all values have one type |
| Get a value | `user.name` | `attrs['size']` |
