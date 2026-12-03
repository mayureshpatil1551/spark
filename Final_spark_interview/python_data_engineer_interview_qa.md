# Python Interview Q&A for Data Engineers (30 Questions)

**Format:** L1 = short answer (10-15 sec). L2 = detailed answer (30-45 sec, speakable). Code where useful.
**Tip:** End answers with "In my project..." so they sound real, not theoretical.

**Sections**
- A. Core Python (Q1-Q8)
- B. Advanced Python (Q9-Q12)
- C. Files, Pandas and Big Data (Q13-Q18)
- D. Coding Questions (Q19-Q22)
- E. Production Practices (Q23-Q28)
- F. Python with Spark (Q29-Q30)

---

# A. Core Python

### Q1. Difference between list, tuple, set and dict?
**L1:** List is ordered and changeable. Tuple is ordered and fixed. Set is unordered with unique values. Dict stores key-value pairs.

**L2:** I use a **list** when order matters and I need to change items, like a batch of rows. A **tuple** is immutable, so it's safe as a dict key or for fixed config. A **set** removes duplicates and gives fast membership checks (average O(1)), good for "is this ID already seen?". A **dict** is a hash map with fast lookups by key, which I use for lookups and mappings, like column rename maps.

```python
ids = [1, 2, 2, 3]
unique = set(ids)                 # {1, 2, 3}
rename = {"cust_id": "customer_id"}
point = (10, 20)                  # immutable
```

### Q2. What are mutable and immutable types? What is the mutable default argument problem?
**L1:** Mutable objects can change after creation (list, dict, set). Immutable ones cannot (int, str, tuple). A mutable default argument is shared between calls, which causes bugs.

**L2:** Python creates a default argument **once**, when the function is defined, not on each call. So a default `[]` keeps growing across calls. The fix is to use `None` as the default and create a new list inside the function.

```python
def add_bad(x, lst=[]):           # bug: same list reused
    lst.append(x); return lst

def add_good(x, lst=None):
    if lst is None:
        lst = []
    lst.append(x); return lst
```

### Q3. Shallow copy vs deep copy?
**L1:** Shallow copy copies the outer object but shares the inner objects. Deep copy copies everything.

**L2:** With a shallow copy (`copy.copy` or `.copy()`), a nested list inside is still the same object, so changing it changes both copies. A deep copy (`copy.deepcopy`) builds fully independent objects, but costs more memory and time. I use deep copy for nested configs I want to modify safely.

```python
import copy
a = [[1, 2], [3]]
b = copy.copy(a);     b[0].append(99)   # a also changes
c = copy.deepcopy(a); c[0].append(77)   # a does not change
```

### Q4. What are generators and why are they useful in data engineering?
**L1:** A generator produces values one at a time using `yield`, so it doesn't hold everything in memory.

**L2:** A list comprehension builds the whole list in memory. A generator creates each item only when asked (lazy evaluation). When I read a very large file or process millions of rows, a generator keeps memory low and constant. The downside is that you can iterate it only once.

```python
def read_lines(path):
    with open(path) as f:
        for line in f:
            yield line.strip()

total = sum(1 for _ in read_lines("big.txt"))   # constant memory
```

### Q5. Iterable vs iterator?
**L1:** An iterable can be looped over (list, str). An iterator is the object that gives the next item, using `__next__`.

**L2:** An iterable has `__iter__` which returns an iterator. The iterator has `__next__`, remembers its position, and raises `StopIteration` at the end. A `for` loop calls `iter()` then `next()` repeatedly. Generators are iterators created with less code.

```python
it = iter([1, 2, 3])
next(it)   # 1
next(it)   # 2
```

### Q6. What are decorators? Write a retry decorator.
**L1:** A decorator wraps a function to add behavior without changing its code, like logging, timing or retry.

**L2:** A decorator is a function that takes a function and returns a new function. In pipelines I use it for **retry** on flaky API or DB calls, using exponential backoff, and for timing. I use `functools.wraps` to keep the original function's name and docs.

```python
import time, functools

def retry(times=3, delay=2):
    def deco(fn):
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            for attempt in range(1, times + 1):
                try:
                    return fn(*args, **kwargs)
                except Exception:
                    if attempt == times:
                        raise
                    time.sleep(delay * 2 ** (attempt - 1))
        return wrapper
    return deco

@retry(times=3, delay=1)
def call_api(): ...
```

### Q7. What are `*args` and `**kwargs`?
**L1:** `*args` takes any number of positional arguments as a tuple. `**kwargs` takes any number of named arguments as a dict.

**L2:** They make functions flexible. I use them in wrappers and decorators that pass arguments through to another function, and for config-driven functions where options differ per source.

```python
def load(table, *cols, **options):
    print(table, cols, options)

load("sales", "id", "amt", mode="append", fmt="delta")
# sales ('id','amt') {'mode':'append','fmt':'delta'}
```

### Q8. Explain lambda, map, filter and reduce.
**L1:** `lambda` is a small anonymous function. `map` applies a function to every item, `filter` keeps items that pass a test, `reduce` combines items into one value.

**L2:** They are handy for quick transformations. In practice I prefer list comprehensions for readability, and use lambda mainly as a `key` for sorting or in Spark RDD code. `reduce` is in `functools`.

```python
from functools import reduce
nums = [1, 2, 3, 4]
sq   = list(map(lambda x: x * x, nums))        # [1, 4, 9, 16]
even = list(filter(lambda x: x % 2 == 0, nums)) # [2, 4]
tot  = reduce(lambda a, b: a + b, nums)         # 10
```

---

# B. Advanced Python

### Q9. What is the GIL? Threading vs multiprocessing vs asyncio?
**L1:** The GIL lets only one thread run Python bytecode at a time. So use threads or asyncio for I/O-bound work, and multiprocessing for CPU-bound work.

**L2:** Because of the GIL, threads don't speed up CPU-heavy code like parsing or calculations. They do help with I/O waiting, like calling many APIs or reading files, because a thread waiting on I/O releases the lock. **Multiprocessing** uses separate processes with their own GIL, so it uses multiple cores but has more memory and data-transfer overhead. **asyncio** handles thousands of I/O tasks in one thread. For truly large data, I use Spark instead.

```python
from concurrent.futures import ThreadPoolExecutor, ProcessPoolExecutor

with ThreadPoolExecutor(max_workers=10) as ex:      # I/O: API calls
    results = list(ex.map(call_api, urls))

with ProcessPoolExecutor() as ex:                   # CPU: heavy compute
    results = list(ex.map(heavy_calc, chunks))
```

### Q10. How do you handle exceptions? Explain try, except, else, finally.
**L1:** `try` runs the code, `except` handles errors, `else` runs if there was no error, and `finally` always runs for cleanup.

**L2:** I catch **specific** exceptions, not a bare `except`, so I don't hide real bugs. I log the error with context, and re-raise if the pipeline should fail. I use `finally` to close connections. For business errors I define custom exceptions, like `SchemaMismatchError`, so the caller can react differently.

```python
class SchemaMismatchError(Exception): pass

try:
    df = load(path)
except FileNotFoundError:
    log.error("File missing: %s", path); raise
except SchemaMismatchError as e:
    quarantine(path); alert(e)
else:
    log.info("Loaded %d rows", len(df))
finally:
    conn.close()
```

### Q11. What are context managers and why use `with`?
**L1:** A context manager sets up and cleans up a resource automatically, even if an error occurs. `with` uses it.

**L2:** With `with open(...)` the file always closes. I use the same pattern for DB connections, locks and temp files. I can write my own with `__enter__` and `__exit__`, or the `@contextmanager` decorator.

```python
from contextlib import contextmanager
import time

@contextmanager
def timer(name):
    start = time.time()
    try:
        yield
    finally:
        print(f"{name} took {time.time() - start:.1f}s")

with timer("load"):
    load_data()
```

### Q12. `is` vs `==`, and what is a hashable object?
**L1:** `==` compares values. `is` checks whether both names point to the same object. Hashable objects have a fixed hash, so they can be dict keys or set members.

**L2:** Use `==` to compare values, and `is` mainly for `None` (`if x is None`). Immutable types like int, str and tuple (of hashables) are hashable. Lists and dicts are not, because they can change. That's why a list can't be a dict key but a tuple can.

```python
a = [1, 2]; b = [1, 2]
a == b      # True  (same values)
a is b      # False (different objects)
```

---

# C. Files, Pandas and Big Data

### Q13. How do you process a 10 GB CSV file that doesn't fit in memory?
**L1:** Read it in chunks, or line by line with a generator, load only the needed columns, and write results incrementally. For truly large data, use Spark.

**L2:** With pandas I use `chunksize`, so each chunk is processed and then freed. I read only the needed columns (`usecols`) and give explicit dtypes to reduce memory. I aggregate per chunk and combine results. If this gets too slow or the data is much bigger, I move to PySpark or load it into a database or Parquet.

```python
import pandas as pd
total = 0
for chunk in pd.read_csv("big.csv", chunksize=500_000,
                         usecols=["id", "amount"],
                         dtype={"id": "int32", "amount": "float32"}):
    total += chunk["amount"].sum()
```

### Q14. Pandas vs PySpark: when do you use which?
**L1:** Pandas for small to medium data on one machine. PySpark for large data that needs distributed processing.

**L2:** Pandas is simple and fast for data that fits in memory (up to a few GB). PySpark spreads data across a cluster, handles TBs, and is fault tolerant, but has startup overhead, so it's slow for tiny data. I use pandas for small lookups and testing, and PySpark for the main pipelines. I can convert with `toPandas()`, but only after reducing the data, because it brings everything to the driver.

### Q15. How do you merge, deduplicate and handle nulls in pandas?
**L1:** Use `merge` (inner/left/right/outer), `drop_duplicates`, and `fillna` or `dropna`.

**L2:** I choose the join type by business need, mostly `left`. I check for duplicate keys before merging, because they multiply rows. For dedupe I sort by a timestamp and keep the latest per key. For nulls, I decide by column: fill with a default, drop, or flag.

```python
df = a.merge(b, on="id", how="left", validate="m:1")   # catches key duplicates
latest = (df.sort_values("updated_at")
            .drop_duplicates(subset="id", keep="last"))
df["amount"] = df["amount"].fillna(0)
```

### Q16. How do you reduce memory usage in pandas?
**L1:** Load only needed columns, use smaller dtypes, use `category` for repeated strings, and process in chunks.

**L2:** By default pandas uses int64 and object (string) types, which waste memory. I set `int32` or `float32` where safe, convert low-cardinality strings (like country or status) to `category`, drop unused columns early, and check usage with `df.memory_usage(deep=True)`. This can cut memory by more than half.

```python
df["country"] = df["country"].astype("category")
df["qty"] = pd.to_numeric(df["qty"], downcast="integer")
df.info(memory_usage="deep")
```

### Q17. CSV vs JSON vs Parquet: which do you use and why?
**L1:** CSV is simple but has no schema or compression. JSON suits nested data. Parquet is columnar, compressed and fast, so it's best for analytics.

**L2:** CSV is row-based text, large, and types are lost. JSON handles nested and semi-structured data (APIs) but is also verbose. **Parquet** stores data by column with the schema, compresses well, and supports column pruning and predicate pushdown, so queries read much less data. I land raw files as they come, and convert to Parquet or Delta in Silver for performance.

```python
df.to_parquet("out.parquet", compression="snappy")
pd.read_parquet("out.parquet", columns=["id", "amount"])   # reads only 2 columns
```

### Q18. How do you flatten nested JSON?
**L1:** Walk through the dict recursively, and join the keys. Or use `pd.json_normalize`.

**L2:** API data often has nested objects and lists. For nested dicts, a recursive function creates keys like `address.city`. Pandas has `json_normalize` for quick flattening. For lists I either explode them into rows or keep them as JSON. In Spark, I use `col("a.b")` and `explode()`.

```python
def flatten(d, parent="", sep="."):
    out = {}
    for k, v in d.items():
        key = f"{parent}{sep}{k}" if parent else k
        if isinstance(v, dict):
            out.update(flatten(v, key, sep))
        else:
            out[key] = v
    return out

flatten({"id": 1, "addr": {"city": "Pune", "pin": 411001}})
# {'id': 1, 'addr.city': 'Pune', 'addr.pin': 411001}

# pandas shortcut
pd.json_normalize(data, sep=".")
```

---

# D. Coding Questions

### Q19. Remove duplicates from a list while keeping order. Find the duplicates.
**L1:** `dict.fromkeys` removes duplicates and keeps order. `Counter` finds the duplicates.

**L2:** A `set` removes duplicates but loses order. Since Python 3.7, dicts keep insertion order, so `dict.fromkeys(lst)` gives unique items in order, in O(n). To find duplicates, I count with `Counter` and keep the ones with count above 1.

```python
from collections import Counter
lst = [3, 1, 3, 2, 1]

unique_ordered = list(dict.fromkeys(lst))               # [3, 1, 2]
dups = [k for k, v in Counter(lst).items() if v > 1]    # [3, 1]
```

### Q20. Count word frequency and get the top N.
**L1:** Use `Counter` and `most_common(n)`.

**L2:** `Counter` is a dict subclass built for counting. It's O(n) and clean. For a huge file I'd read line by line and update the counter, so memory stays low. In Spark, this is the same as `groupBy().count()`.

```python
from collections import Counter
text = "data is big data is fun"
Counter(text.split()).most_common(2)    # [('data', 2), ('is', 2)]
```

### Q21. Check palindrome and anagram. Reverse a string.
**L1:** Palindrome: compare the string with its reverse. Anagram: compare sorted letters or character counts.

**L2:** I clean the input first (lowercase, remove spaces). Palindrome check with slicing is O(n). For anagrams, comparing `Counter` is O(n), which is better than sorting at O(n log n).

```python
s = "madam"
s == s[::-1]                                      # True (palindrome)

from collections import Counter
Counter("listen") == Counter("silent")            # True (anagram)

"hello"[::-1]                                     # 'olleh'
```

### Q22. Find the second highest number without sorting. Two-sum problem.
**L1:** Track the largest and second largest in one pass. For two-sum, use a dict of seen values.

**L2:** Sorting is O(n log n), but a single loop is O(n). For two-sum, brute force is O(n²). Using a dict to store numbers I've seen, I find the pair in one pass, O(n).

```python
def second_highest(nums):
    first = second = float("-inf")
    for n in nums:
        if n > first:
            first, second = n, first
        elif first > n > second:
            second = n
    return None if second == float("-inf") else second

def two_sum(nums, target):
    seen = {}
    for i, n in enumerate(nums):
        if target - n in seen:
            return [seen[target - n], i]
        seen[n] = i

second_highest([5, 1, 9, 9, 7])   # 7
two_sum([2, 7, 11, 15], 9)        # [0, 1]
```

---

# E. Production Practices

### Q23. How do you build an API ingestion with pagination and retry?
**L1:** Loop through pages until there are no more results, use a session with retry and backoff, and handle errors and rate limits.

**L2:** I use `requests.Session` with a retry adapter for temporary errors (429, 500, 502, 503). I set a timeout on every call. I loop with the next-page token or page number, and write each page out as I go, so memory stays low. I log progress, and save the last successful page, so a failed run can resume.

```python
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

s = requests.Session()
s.mount("https://", HTTPAdapter(max_retries=Retry(
    total=5, backoff_factor=1, status_forcelist=[429, 500, 502, 503])))

def fetch_all(url):
    page = 1
    while True:
        r = s.get(url, params={"page": page}, timeout=30)
        r.raise_for_status()
        data = r.json()["results"]
        if not data:
            break
        yield from data
        page += 1
```

### Q24. How do you use logging instead of print?
**L1:** Logging has levels, timestamps, and can write to files or monitoring tools. Print has none of that.

**L2:** In production I use the `logging` module with levels (DEBUG, INFO, WARNING, ERROR). It adds timestamps and module names, and I can route logs to files or Azure Monitor. I log key events: start, row counts, durations, and errors with context. I never log secrets or personal data.

```python
import logging
logging.basicConfig(level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s - %(message)s")
log = logging.getLogger("orders_pipeline")

log.info("Loaded %d rows from %s", n, path)
log.exception("Load failed")      # includes stack trace
```

### Q25. How do you manage configs and secrets in Python pipelines?
**L1:** Keep config in files or environment variables, and secrets in a vault. Never hard-code them.

**L2:** I keep non-secret settings (paths, table names) in YAML/JSON config, so I can change a source without changing code. Secrets go in Azure Key Vault, or a Databricks secret scope, and I read them at runtime. Locally I use environment variables or a `.env` file that's not committed to Git. I use a different config per environment (dev, test, prod).

```python
import os, yaml
cfg = yaml.safe_load(open("config/prod.yaml"))
db_pwd = os.environ["DB_PASSWORD"]                    # local / CI
# Databricks:  dbutils.secrets.get(scope="kv", key="db-password")
```

### Q26. How do you write unit tests for data pipelines?
**L1:** Use `pytest`, test small functions with sample data, and mock external systems like APIs and databases.

**L2:** I keep transformation logic in pure functions, so I can test them without a cluster. I test normal cases, edge cases (nulls, empty input) and bad data. For APIs and DBs I use `unittest.mock.patch`. I run the tests in CI before deploying. For Spark logic, I use a small local SparkSession with tiny DataFrames.

```python
# transform.py
def clean_amount(x):
    return round(float(x), 2)

# test_transform.py
import pytest
from transform import clean_amount

def test_clean_amount():
    assert clean_amount("10.456") == 10.46

def test_bad_value():
    with pytest.raises(ValueError):
        clean_amount("abc")
```

### Q27. How do you design reusable pipeline code with OOP?
**L1:** Create a base class with the common steps (extract, transform, load) and let each source override the parts that differ.

**L2:** I define an abstract base class with `extract`, `transform`, `load` and a `run` method that calls them in order with logging and error handling. Each new source is a small subclass. This is how config-driven frameworks cut new-source onboarding time, because shared logic lives in one place. I use abstract methods so a subclass can't forget a step.

```python
from abc import ABC, abstractmethod

class Pipeline(ABC):
    @abstractmethod
    def extract(self): ...
    @abstractmethod
    def transform(self, df): ...
    @abstractmethod
    def load(self, df): ...

    def run(self):
        df = self.extract()
        df = self.transform(df)
        self.load(df)

class OrdersPipeline(Pipeline):
    def extract(self): ...
    def transform(self, df): ...
    def load(self, df): ...
```

### Q28. How do you validate data with type hints, dataclasses and Pydantic?
**L1:** Type hints document the expected types. Dataclasses reduce boilerplate. Pydantic validates data at runtime.

**L2:** Type hints don't enforce anything by themselves, but help readability and tools like mypy. `dataclass` auto-creates `__init__` and `__repr__` for simple records. **Pydantic** goes further: it checks types and rules when the object is created. I use it to validate configs and incoming records, so bad data fails early with a clear message.

```python
from pydantic import BaseModel, field_validator

class Order(BaseModel):
    order_id: int
    amount: float

    @field_validator("amount")
    @classmethod
    def non_negative(cls, v):
        if v < 0:
            raise ValueError("amount must be >= 0")
        return v

Order(order_id="5", amount=10.5)     # order_id converted to int 5
Order(order_id=1, amount=-3)         # raises ValidationError
```

---

# F. Python with Spark

### Q29. How do you make a Python pipeline idempotent?
**L1:** Make a rerun give the same result: overwrite by partition or upsert with a key, and pass fixed inputs like the batch date.

**L2:** The job takes a batch date or watermark as a parameter. It reads exactly that slice, and writes with overwrite-by-partition (or MERGE on the business key), instead of appending blindly. I also track run status, so a retry doesn't process the same data twice. Then retries after failures are safe, and backfills are simple loops over dates.

```python
def run(batch_date: str):
    df = extract(batch_date)                      # only this date
    (df.write.format("delta").mode("overwrite")
       .option("replaceWhere", f"load_date = '{batch_date}'")
       .saveAsTable("silver.orders"))

for d in date_range("2026-01-01", "2026-01-31"):  # backfill
    run(d)
```

### Q30. Python UDF vs built-in function vs Pandas UDF in PySpark?
**L1:** Built-in functions are fastest. Pandas UDFs are the next best. Plain Python UDFs are the slowest, so use them last.

**L2:** A plain Python UDF sends data from the JVM to a Python process row by row, and Spark's optimizer (Catalyst) can't see inside it. That makes it slow. **Built-in functions** run inside the JVM and are optimized, so I always try them first. If I truly need custom Python logic, I use a **Pandas UDF**, which moves data in batches using Arrow and is much faster than a plain UDF.

```python
from pyspark.sql.functions import upper, trim, col, pandas_udf
import pandas as pd

df = df.withColumn("name", upper(trim(col("name"))))     # best: built-in

@pandas_udf("string")                                     # custom logic, vectorized
def clean(s: pd.Series) -> pd.Series:
    return s.str.strip().str.upper()

df = df.withColumn("name", clean(col("name")))
```

---

# Quick Revision

| Topic | Say this |
|---|---|
| Memory | generators, chunking, dtypes, usecols |
| Speed | threads for I/O, processes for CPU, Spark for big data |
| Safety | specific exceptions, retry with backoff, idempotent writes |
| Quality | pytest, Pydantic, logging, no hard-coded secrets |
| Spark | built-in > Pandas UDF > Python UDF |
| Always | end with "In my project, I did this and the result was ..." |
