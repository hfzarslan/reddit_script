---
name: pharma-spark-targeting
description: |
  Build and optimize Scala Spark applications for pharmaceutical provider targeting and network
  analysis. Specializes in healthcare claims data processing (DX/RX/PX), practitioner network
  analysis, leader identification algorithms, and business logic transformations. Includes
  domain expertise in Spark optimization, Scala functional programming, and pharma targeting
  patterns.

  This skill should be used when developing Spark jobs for practitioner targeting, implementing
  business logic transformations, building new client projects, optimizing Spark performance,
  or debugging existing pharmaceutical analytics pipelines.
---

# Pharmaceutical Spark Targeting Development

Build production-grade Scala Spark applications for healthcare provider targeting, network analysis, and pharmaceutical analytics.

## What This Skill Does

- **Write Business Logic**: Transform claims data into actionable insights (leader scoring, resonance, centrality)
- **Build Client Projects**: Scaffold new pharmaceutical client projects following proven patterns
- **Optimize Spark Jobs**: Apply performance optimizations (caching, partitioning, shuffle reduction)
- **Debug & Fix**: Troubleshoot Spark jobs, identify bottlenecks, fix data quality issues
- **Domain Intelligence**: Apply healthcare data models, network analysis, and targeting algorithms

## What This Skill Does NOT Do

- Data infrastructure setup (cluster provisioning, S3 bucket configuration)
- Production deployment and CI/CD pipelines
- Front-end or API development
- Data quality monitoring dashboards

---

## Before Implementation

Gather context to ensure successful implementation:

| Source | Gather |
|--------|--------|
| **Codebase** | Existing patterns in `/Code/spark_targeting_2.0/src/main/scala/`, common utilities, schemas |
| **Conversation** | User's specific business requirements, client, indication, data sources, metrics needed |
| **Skill References** | Spark patterns, healthcare schemas, business logic algorithms from `references/` |
| **Project Config** | Client-specific paths, filters (diagnosis codes, drugs), time periods from Project files |

Ensure all required context is gathered before implementing.

---

## Development Workflow

### 1. Understand Requirements

**Clarify with user:**
- Client/indication (e.g., "GSK Asthma", "Alexion NF1")
- Data sources available (claims files, practitioner files, territory files)
- Business metrics needed (leaders, resonance, activity deciles, referral networks)
- Geographic scope (national vs. regional, CBSA-level)
- Output format (JSON for app, CSV for reporting)

### 2. Review Existing Patterns

**Check codebase for similar projects:**
```bash
# Find similar indication projects
grep -r "diagnosisCodes.*Q85" src/main/scala/  # Rare disease example
grep -r "focusDrugs.*DUPIXENT" src/main/scala/  # Respiratory example

# Identify reusable components
ls src/main/scala/common/  # Shared utilities
```

**Review key patterns:**
- `{Client}{Indication}Main.scala` - Orchestration pattern
- `{Client}{Indication}Project.scala` - Configuration pattern
- `common/` - Reusable transformations and schemas

### 3. Scaffold Project Structure

**For new client projects:**
```scala
// Create project configuration
object {Client}{Indication}Project {
  val AWS_DATA = "s3://targettest/Projects/{Client}/{Project}/{Quarter}/Data/"
  val AWS_INTERIM = "s3://targettest/Projects/{Client}/{Project}/{Quarter}/Interim/"
  val AWS_RESULT = "s3://targettest/Projects/{Client}/{Project}/{Quarter}/Results/"

  val diagnosisCodes = Seq("J45.0", "J45.20", ...)  // ICD-10 codes
  val focusDrugs = Seq("DUPIXENT", "TRELEGY", ...)
  val myDrug = Seq("DUPIXENT")

  val startMonth = "201901"
  val endMonth = "202312"
}

// Create main orchestrator
object {Client}{Indication}Main {
  def generateAllFiles(spark: SparkSession): Unit = {
    // Step-by-step pipeline
    generateFilterPractitioner(spark)
    generateReferralNetwork(spark)
    generateLeaders(spark)
    generateTargetJson(spark)
  }
}
```

See `assets/templates/` for complete project templates.

### 4. Implement Business Logic

**Common transformation patterns:**

**A. Practitioner Filtering**
```scala
def filterPractitioners(spark: SparkSession): DataFrame = {
  import spark.implicits._

  val dfPract = loadPipeCsvFile(spark, practFile, practSchema)
  val dfSpec = loadCommaCsvFile(spark, specFile, specSchema)

  dfPract
    .join(dfSpec, Seq("specCode"), "inner")  // Join with specialties
    .filter($"state".isin(targetStates: _*))  // Geographic filter
    .filter($"specName".isin(targetSpecs: _*))  // Specialty filter
    .select("physID", "npiID", "firstName", "lastName", "specCode", "geog")
    .distinct()
}
```

**B. Diagnosis-Based Patient Identification**
```scala
def identifyPatients(spark: SparkSession): DataFrame = {
  import spark.implicits._

  val dfDx = loadPipeCsvFile(spark, dxFactFile, dxSchema)

  dfDx
    .filter($"DiagnosisCode".isin(diagnosisCodes: _*))  // Filter by ICD-10
    .filter($"MonthID" >= startMonth && $"MonthID" <= endMonth)
    .select("physID", "PatientID", "DiagnosisCode", "MonthID")
    .distinct()
}
```

**C. Referral Network Generation**
```scala
def generateReferrals(spark: SparkSession): DataFrame = {
  import spark.implicits._

  val dfPatients = identifyPatients(spark).cache()

  // Self-join to find referrals (same patient, different practitioner)
  dfPatients.as("src")
    .join(dfPatients.as("tgt"),
          $"src.PatientID" === $"tgt.PatientID" &&
          $"src.physID" =!= $"tgt.physID")
    .groupBy($"src.physID".as("srcPhysID"), $"tgt.physID".as("tgtPhysID"))
    .agg(
      countDistinct("PatientID").as("referralCount"),
      countDistinct($"src.DiagnosisCode").as("uniqueDx")
    )
    .filter($"referralCount" >= minReferrals)
}
```

**D. Leader Scoring Algorithm**
```scala
def calculateLeaderScore(spark: SparkSession): DataFrame = {
  import spark.implicits._

  val dfCentrality = loadCentralityMetrics(spark)
  val dfActivity = loadActivityMetrics(spark)
  val dfResonance = loadResonanceMetrics(spark)

  dfCentrality
    .join(dfActivity, Seq("physID"), "left")
    .join(dfResonance, Seq("physID"), "left")
    .withColumn("leaderScore",
      ($"inboundCentrality" * 0.4) +
      ($"patientCount" * 0.3) +
      ($"rxActivity" * 0.2) +
      ($"resonance" * 0.1)
    )
    .withColumn("leaderRank",
      row_number().over(Window.partitionBy("geog").orderBy(desc("leaderScore")))
    )
    .filter($"leaderRank" <= topN)
}
```

See `references/business-logic-patterns.md` for complete algorithms.

### 5. Optimize Spark Performance

**Apply optimization checklist:**

- [ ] **Cache frequently used DataFrames**
  ```scala
  val dfPract = loadPractitioners(spark).cache()
  dfPract.count()  // Materialize cache
  ```

- [ ] **Use broadcast joins for small tables**
  ```scala
  import org.apache.spark.sql.functions.broadcast
  dfLarge.join(broadcast(dfSmall), Seq("key"))
  ```

- [ ] **Reduce shuffles with proper partitioning**
  ```scala
  df.repartition($"physID")  // Partition by join key before join
  ```

- [ ] **Filter early, project late**
  ```scala
  // Good: Filter first, then project
  df.filter($"state" === "CA").select("physID", "name")

  // Bad: Project first, then filter
  df.select("physID", "name", "state").filter($"state" === "CA")
  ```

- [ ] **Use countDistinct sparingly (prefer approx_count_distinct)**
  ```scala
  df.groupBy("physID").agg(approx_count_distinct("PatientID", 0.05))
  ```

See `references/spark-optimization.md` for comprehensive patterns.

### 6. Test and Validate

**Data quality checks:**
```scala
def validateOutput(df: DataFrame): Unit = {
  println(s"Total records: ${df.count()}")
  println(s"Distinct practitioners: ${df.select("physID").distinct().count()}")
  println(s"Null check:")
  df.select(df.columns.map(c => sum(when(col(c).isNull, 1).otherwise(0)).as(c)): _*).show()
}
```

**Unit test pattern:**
```scala
class LeaderScoringTest extends AnyFunSuite with BeforeAndAfter {
  var spark: SparkSession = _

  before {
    spark = SparkSession.builder()
      .appName("test")
      .master("local[*]")
      .getOrCreate()
  }

  test("leader scoring calculates correct weights") {
    val testData = Seq(
      ("P1", 100, 50, 0.8),
      ("P2", 80, 40, 0.6)
    ).toDF("physID", "inbound", "rxCount", "resonance")

    val result = calculateLeaderScore(testData)
    assert(result.filter($"physID" === "P1").first().getDouble("score") > 0.5)
  }
}
```

### 7. Export Results

**CSV export for reporting:**
```scala
exportDataFrameToCSV(
  spark,
  df,
  outputPath,
  header = true,
  delimiter = "|"
)
```

**JSON export for applications:**
```scala
def generateTargetJson(spark: SparkSession): Unit = {
  val dfTarget = prepareTargetData(spark)

  dfTarget
    .toJSON
    .coalesce(1)
    .write
    .mode(SaveMode.Overwrite)
    .text(s"${AWS_RESULT}target_persons.json")
}
```

---

## Common Patterns Library

### Data Loading Patterns

```scala
// Load pipe-delimited claims file
val dfDx = spark.read
  .option("header", "true")
  .option("delimiter", "|")
  .option("quote", "\"")
  .option("escape", "\\")
  .schema(dxSchema)
  .csv(dxFilePath)

// Load with error handling
val dfPract = Try(loadPipeCsvFile(spark, practFile, practSchema)) match {
  case Success(df) => df
  case Failure(e) =>
    println(s"Failed to load: ${e.getMessage}")
    spark.emptyDataFrame
}
```

### Aggregation Patterns

```scala
// Activity metrics with window functions
import org.apache.spark.sql.expressions.Window

val w = Window.partitionBy("physID").orderBy(desc("claimCount"))

dfActivity
  .withColumn("rank", row_number().over(w))
  .withColumn("percentile", percent_rank().over(w))
  .filter($"rank" <= 10)
```

### Join Patterns

```scala
// Left join with coalesce for nulls
dfLeft
  .join(dfRight, Seq("physID"), "left")
  .withColumn("rxCount", coalesce($"rxCount", lit(0)))

// Anti-join for exclusions
dfAll.join(dfOptOut, Seq("physID"), "left_anti")
```

### Schema Patterns

```scala
import org.apache.spark.sql.types._

val physicianSchema = StructType(Seq(
  StructField("physID", StringType, nullable = false),
  StructField("npiID", StringType, nullable = true),
  StructField("firstName", StringType, nullable = true),
  StructField("lastName", StringType, nullable = true),
  StructField("specCode", StringType, nullable = true),
  StructField("state", StringType, nullable = true),
  StructField("geog", StringType, nullable = true)  // CBSA code
))
```

---

## Quick Reference

### Essential Files to Review

| File Type | Location | Purpose |
|-----------|----------|---------|
| Common schemas | `common/CommonSchema.scala` | Standard data structures |
| Load utilities | `util/LoadUtil.scala` | File I/O helpers |
| Example project | `Alexion/nf1/AlexionNF1ONMain.scala` | Complete pipeline pattern |
| Project config | `{Client}/{Indication}Project.scala` | Configuration template |

### Key Spark Imports

```scala
import org.apache.spark.sql.{SparkSession, DataFrame, SaveMode}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.types._
```

### Common Business Metrics

| Metric | Formula | Purpose |
|--------|---------|---------|
| Centrality | Sum of inbound referral weights | Influence in network |
| Resonance | (MyDrug RX / Total RX) * 100 | Drug affinity |
| Activity Decile | Ranking into 10 groups by RX volume | Market segmentation |
| Patient Count | Distinct patients treated | Practice size |
| Referral Strength | Distinct patients shared between practitioners | Connection weight |

---

## Reference Files

| File | Purpose |
|------|---------|
| `references/healthcare-data-models.md` | Claims schemas, ICD-10/NDC codes, practitioner models |
| `references/spark-optimization.md` | Performance tuning, caching, shuffles, partitioning |
| `references/business-logic-patterns.md` | Leader scoring, centrality, resonance, decile algorithms |
| `references/scala-best-practices.md` | Functional programming, case classes, implicits |
| `assets/templates/project-template.scala` | New client project scaffold |
| `assets/templates/main-template.scala` | Main orchestration template |

---

## Troubleshooting

### Common Issues

| Issue | Cause | Solution |
|-------|-------|----------|
| OutOfMemoryError | Insufficient executor memory | Increase `spark.executor.memory`, add `.cache()` strategically |
| Shuffle errors | Large partition skew | Repartition before joins, use salting for skewed keys |
| Slow joins | Missing broadcast hints | Use `broadcast()` for small tables (<1GB) |
| Null pointer exceptions | Schema mismatches | Validate schemas, use `coalesce()` for null handling |
| File not found | Wrong S3 path | Verify paths in Project.scala, check AWS credentials |

### Debug Commands

```scala
// Inspect DataFrame schema
df.printSchema()

// Check partition distribution
df.rdd.partitions.length
df.groupBy(spark_partition_id()).count().show()

// Explain query plan
df.explain(extended = true)

// Sample data for inspection
df.show(20, truncate = false)
df.describe().show()
```

---

## Best Practices

1. **Always cache frequently used DataFrames**: Especially after expensive joins/filters
2. **Use explicit schemas**: Avoid schema inference for production code
3. **Partition by join keys**: Reduce shuffles with strategic repartitioning
4. **Filter early**: Apply filters before joins and aggregations
5. **Use appropriate file formats**: Parquet for intermediate files, CSV/JSON for outputs
6. **Validate data quality**: Add null checks and count validations
7. **Follow naming conventions**: `{Client}{Indication}*.scala` pattern
8. **Document business logic**: Add comments explaining scoring algorithms
9. **Reuse common code**: Extract to `common/` package for cross-project use
10. **Test with small datasets first**: Use `.limit(1000)` for development
