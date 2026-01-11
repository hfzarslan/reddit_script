# Spark Optimization Patterns

## Performance Principles

1. **Minimize data movement** (shuffles)
2. **Cache strategically** (not everything)
3. **Partition appropriately** (too few = underutilized, too many = overhead)
4. **Filter early, select late**
5. **Use appropriate join strategies**

---

## Caching Strategies

### When to Cache

✅ **DO cache when:**
- DataFrame used multiple times in workflow
- After expensive transformations (joins, aggregations)
- Before iterative operations
- Small to medium datasets (<10GB per partition)

❌ **DON'T cache when:**
- DataFrame used only once
- Very large datasets that don't fit in memory
- Simple read operations with no transformations

### How to Cache

```scala
// Basic caching
val dfPract = loadPractitioners(spark).cache()
dfPract.count()  // IMPORTANT: Materialize the cache

// Cache with storage level
import org.apache.spark.storage.StorageLevel
df.persist(StorageLevel.MEMORY_AND_DISK)  // Spill to disk if needed

// Unpersist when done
df.unpersist()
```

### Caching Pattern for Claims Data

```scala
def processClaims(spark: SparkSession): Unit = {
  // Load and filter (expensive), cache result
  val dfDx = loadPipeCsvFile(spark, dxFile, dxSchema)
    .filter($"DiagnosisCode".isin(diagnosisCodes: _*))
    .filter($"MonthID" >= startMonth)
    .cache()

  dfDx.count()  // Materialize

  // Now use multiple times without re-loading
  val dfPatients = generatePatients(dfDx)
  val dfActivity = generateActivity(dfDx)
  val dfReferrals = generateReferrals(dfDx)

  // Cleanup
  dfDx.unpersist()
}
```

---

## Join Optimization

### Broadcast Joins

**Use for small tables (<1GB):**

```scala
import org.apache.spark.sql.functions.broadcast

// Small specialty reference table
val dfSpec = loadSpecialties(spark)  // Assume 10MB

// Broadcast to all executors (no shuffle)
dfPract.join(broadcast(dfSpec), Seq("specCode"), "inner")
```

**Automatic broadcast threshold:**
```scala
// Set in SparkConf or runtime
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 10485760)  // 10MB
```

### Sort-Merge Joins

**For large-to-large joins:**

```scala
// Pre-partition both sides by join key to avoid shuffle
val dfLeft = dfPatients.repartition($"physID")
val dfRight = dfClaims.repartition($"physID")

// Join on partitioned column
dfLeft.join(dfRight, Seq("physID"), "inner")
```

### Join Strategies Comparison

| Join Type | Data Size | Strategy | Shuffle? |
|-----------|-----------|----------|----------|
| Small-Large | <10MB - any | Broadcast | No |
| Large-Large, sorted | Any | Sort-Merge | Yes |
| Large-Large, skewed | Any | Salted Join | Yes (distributed) |

### Avoiding Shuffle with Pre-Partitioning

```scala
// Bad: Multiple shuffles
val df1 = dfA.join(dfB, Seq("physID"))
val df2 = df1.join(dfC, Seq("physID"))  // Another shuffle!

// Good: Partition once, reuse
val dfA_part = dfA.repartition($"physID")
val dfB_part = dfB.repartition($"physID")
val dfC_part = dfC.repartition($"physID")

val df1 = dfA_part.join(dfB_part, Seq("physID"))
val df2 = df1.join(dfC_part, Seq("physID"))  // No shuffle!
```

---

## Aggregation Optimization

### Approximate Aggregations

**For large cardinality distinct counts:**

```scala
// Exact (slow for high cardinality)
df.groupBy("physID").agg(countDistinct("PatientID").as("patientCount"))

// Approximate (much faster, ~2% error)
df.groupBy("physID").agg(
  approx_count_distinct("PatientID", 0.05).as("patientCount")
)
```

### Pre-Aggregation Pattern

```scala
// Bad: Aggregate entire dataset
dfClaims
  .groupBy("physID", "brand", "monthID")
  .agg(countDistinct("PatientID"))

// Good: Filter first, then aggregate
dfClaims
  .filter($"brand".isin(focusDrugs: _*))  // Reduce data early
  .filter($"monthID" >= startMonth)
  .groupBy("physID", "brand", "monthID")
  .agg(countDistinct("PatientID"))
```

### Window Function Optimization

```scala
import org.apache.spark.sql.expressions.Window

// Specify partition columns explicitly
val w = Window.partitionBy("physID").orderBy(desc("rxCount"))

// Use row_number() instead of rank() when exact order matters
df.withColumn("rank", row_number().over(w))
  .filter($"rank" <= 10)  // Filter immediately after window

// For large partitions, consider repartitioning first
df.repartition($"physID")
  .withColumn("rank", row_number().over(w))
```

---

## Partitioning Strategies

### Default Partitioning

```scala
// Check current partitions
df.rdd.partitions.length

// Default = spark.default.parallelism (usually 200)
spark.conf.get("spark.sql.shuffle.partitions")  // "200"
```

### Optimal Partition Count

**Rule of thumb:**
- 2-4 partitions per CPU core
- Partition size: 128MB - 1GB each
- Total partitions = (Total data size) / (Target partition size)

**Example:**
```scala
// 100GB data, target 256MB per partition
val optimalPartitions = (100 * 1024) / 256  // = 400

spark.conf.set("spark.sql.shuffle.partitions", "400")
```

### Repartition vs Coalesce

```scala
// Repartition: Full shuffle, can increase or decrease
df.repartition(100)  // Shuffle all data
df.repartition($"physID")  // Partition by column

// Coalesce: No shuffle, can only decrease
df.coalesce(10)  // Combine partitions without shuffle
```

**When to use:**
- `repartition()`: Before expensive joins/aggregations, to distribute evenly
- `coalesce()`: Before writing output, to reduce file count

### Partition Skew Handling

```scala
// Detect skew
df.groupBy(spark_partition_id()).count().orderBy(desc("count")).show()

// Solution: Salting (add random key to distribute hot keys)
import scala.util.Random

val dfSalted = df.withColumn("salt", (rand() * 10).cast("int"))
  .repartition($"physID", $"salt")  // Distribute skewed keys

// Process and remove salt
val result = dfSalted
  .groupBy("physID", "salt")
  .agg(sum("value"))
  .groupBy("physID")
  .agg(sum("value"))  // Re-aggregate without salt
```

---

## Filter and Selection Optimization

### Predicate Pushdown

**Leverage early filtering:**

```scala
// Good: Filter pushed to data source (if possible)
spark.read
  .parquet("s3://data/")
  .filter($"state" === "CA")  // Parquet can skip blocks
  .select("physID", "name")

// Better: Explicit filter before expensive operations
val df = loadPipeCsvFile(spark, path, schema)
df.filter($"specCode".isin(targetSpecs: _*))  // Reduce data early
  .join(dfOther, Seq("physID"))
```

### Column Pruning

```scala
// Bad: Select all columns, then filter
df.join(dfLarge, Seq("physID"))
  .select("physID", "name", "specCode")

// Good: Select early
val dfSmall = dfLarge.select("physID", "specCode")
df.join(dfSmall, Seq("physID"))
```

---

## Memory Management

### Executor Memory Configuration

```bash
spark-submit \
  --executor-memory 16G \
  --executor-cores 4 \
  --conf spark.memory.fraction=0.75 \       # Execution + storage memory
  --conf spark.memory.storageFraction=0.5   # Storage fraction of unified memory
```

**Memory breakdown:**
- 60% execution + storage (spark.memory.fraction)
- 40% user data structures, internal metadata

### OutOfMemory Troubleshooting

**Symptoms:**
- `java.lang.OutOfMemoryError: Java heap space`
- Executor crashes during shuffle

**Solutions:**

1. **Increase executor memory:**
   ```bash
   --executor-memory 32G
   ```

2. **Reduce partition size:**
   ```scala
   spark.conf.set("spark.sql.shuffle.partitions", "800")  // More, smaller partitions
   ```

3. **Cache less data:**
   ```scala
   df.unpersist()  // Free cached data
   ```

4. **Use disk spilling:**
   ```scala
   df.persist(StorageLevel.MEMORY_AND_DISK)
   ```

---

## File I/O Optimization

### Reading CSV Efficiently

```scala
// Specify schema (avoid inference)
val df = spark.read
  .option("header", "true")
  .option("delimiter", "|")
  .option("quote", "\"")
  .option("escape", "\\")
  .schema(predefinedSchema)  // IMPORTANT: Avoid schema inference
  .csv(path)
```

### Writing Output Efficiently

```scala
// Bad: Single file output (slow)
df.coalesce(1).write.csv(path)

// Good: Partitioned output
df.repartition(10)
  .write
  .mode(SaveMode.Overwrite)
  .option("header", "true")
  .option("delimiter", "|")
  .csv(path)

// For specific single file (use util function)
exportDataFrameToCSV(spark, df, path, header = true, delimiter = "|")
```

### Parquet for Intermediate Files

```scala
// Write intermediate results as Parquet (compressed, columnar)
dfFiltered.write
  .mode(SaveMode.Overwrite)
  .parquet(s"${AWS_INTERIM}filtered_practitioners.parquet")

// Read back efficiently
val df = spark.read.parquet(s"${AWS_INTERIM}filtered_practitioners.parquet")
```

---

## Query Execution Analysis

### Explain Plan

```scala
// Physical plan
df.explain()

// Extended plan (logical + physical + cost)
df.explain(extended = true)

// Look for:
// - "Exchange" = Shuffle
// - "BroadcastExchange" = Broadcast join
// - "FileScan" = Data source scan
```

### Spark UI Analysis

**Access at:** `http://<driver>:4040`

**Key tabs:**
- **Jobs**: Overall execution timeline
- **Stages**: Shuffle and task details
- **Storage**: Cached DataFrames
- **SQL**: Query plans and metrics

**Look for:**
- Long-running stages (bottlenecks)
- Skewed tasks (partition imbalance)
- Shuffle read/write sizes (data movement)

---

## Common Anti-Patterns

### ❌ Anti-Pattern 1: Over-Caching

```scala
// Bad: Cache everything
val df1 = loadData(spark).cache()
val df2 = df1.filter(...).cache()
val df3 = df2.select(...).cache()  // Unnecessary!

// Good: Cache strategically
val df1 = loadData(spark).cache()
df1.count()
val df2 = df1.filter(...)
val df3 = df2.select(...)  // No cache needed
```

### ❌ Anti-Pattern 2: Too Many Small Files

```scala
// Bad: 1000 tiny files
df.repartition(1000).write.csv(path)

// Good: Reasonable file count
df.coalesce(10).write.csv(path)
```

### ❌ Anti-Pattern 3: Collect Large Datasets

```scala
// Bad: Bring all data to driver
val allData = df.collect()  // OOM if df is large!

// Good: Use distributed operations
df.foreach(row => process(row))
```

### ❌ Anti-Pattern 4: Multiple Passes Over Data

```scala
// Bad: Scan data multiple times
val count1 = df.filter($"state" === "CA").count()
val count2 = df.filter($"state" === "NY").count()

// Good: Single pass
df.groupBy("state").count()
  .filter($"state".isin("CA", "NY"))
```

---

## Optimization Checklist

Before finalizing a Spark job:

- [ ] **Schema defined explicitly** (no inference)
- [ ] **Filters applied early** (before joins/aggregations)
- [ ] **Frequently used DataFrames cached** (with `.count()` to materialize)
- [ ] **Appropriate join strategy** (broadcast for small tables)
- [ ] **Partition count tuned** (2-4x cores, 128MB-1GB per partition)
- [ ] **Skewed joins handled** (salting if needed)
- [ ] **Columns pruned** (select only needed columns)
- [ ] **Explain plan reviewed** (minimize shuffles)
- [ ] **Approximate aggregations used** (for high cardinality)
- [ ] **Output file count reasonable** (<100 files)

---

## Performance Tuning by Use Case

### Large Join Performance

```scala
// Optimize large DX-RX join
val dfDx = loadDxFact(spark)
  .filter($"DiagnosisCode".isin(diagnosisCodes: _*))
  .select("physID", "PatientID", "MonthID")  // Prune early
  .repartition($"PatientID")  // Partition by join key
  .cache()

val dfRx = loadRxFact(spark)
  .filter($"Brand".isin(focusDrugs: _*))
  .select("physID", "PatientID", "MonthID")
  .repartition($"PatientID")  // Same partition key

// Join will not shuffle (already co-partitioned)
val dfJoined = dfDx.join(dfRx, Seq("PatientID", "MonthID"), "inner")
```

### Aggregation Performance

```scala
// Optimize decile calculation
val dfActivity = dfRx
  .filter($"Brand".isin(focusDrugs: _*))
  .groupBy("physID")
  .agg(
    approx_count_distinct("PatientID", 0.05).as("patientCount"),
    count("ClaimID").as("rxCount")
  )
  .cache()  // Cache for percentile calculation

// Calculate percentiles (expensive, benefits from cache)
val percentiles = dfActivity.stat.approxQuantile("rxCount",
  Array(0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9), 0.05)
```

### Window Function Performance

```scala
// Optimize top-N per group
import org.apache.spark.sql.expressions.Window

// Repartition by window partition key first
val dfPartitioned = df.repartition($"physID")

val w = Window.partitionBy("physID").orderBy(desc("rxCount"))

dfPartitioned
  .withColumn("rank", row_number().over(w))
  .filter($"rank" <= 10)  // Filter immediately
```
