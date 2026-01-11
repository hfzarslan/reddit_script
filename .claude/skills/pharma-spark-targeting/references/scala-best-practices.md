# Scala Best Practices for Spark Development

## Functional Programming Patterns

### Immutability

**Prefer immutable data structures:**

```scala
// Good: Immutable transformations
val df1 = loadData(spark)
val df2 = df1.filter($"state" === "CA")
val df3 = df2.select("physID", "name")

// Bad: Mutable variables
var df = loadData(spark)
df = df.filter($"state" === "CA")  // Don't reassign
```

### Function Composition

```scala
// Define transformation functions
def filterByState(state: String)(df: DataFrame): DataFrame =
  df.filter($"state" === state)

def selectColumns(cols: String*)(df: DataFrame): DataFrame =
  df.select(cols.map(col): _*)

// Compose transformations
val transform = filterByState("CA") _ andThen selectColumns("physID", "name")
val result = transform(dfInput)

// Or use .transform()
dfInput
  .transform(filterByState("CA"))
  .transform(selectColumns("physID", "name"))
```

### Higher-Order Functions

```scala
// Map over sequences
val states = Seq("CA", "NY", "TX")
val dfs = states.map(state => dfAll.filter($"state" === state))

// FlatMap for flattening
val allDiagnoses = patients.flatMap(p => p.diagnosisCodes)

// Filter and map
val highValuePractitioners = practitioners
  .filter(_.patientCount > 100)
  .map(p => (p.physID, p.leaderScore))
```

---

## Case Classes and Data Modeling

### Define Domain Models

```scala
// Domain models as case classes
case class Practitioner(
  physID: String,
  npiID: String,
  firstName: String,
  lastName: String,
  specCode: String,
  state: String,
  geog: String
)

case class ReferralEdge(
  srcPhysID: String,
  tgtPhysID: String,
  patientCount: Int,
  weight: Double
)

// Use with Datasets (typed API)
val dsPractitioners: Dataset[Practitioner] = df.as[Practitioner]
dsPractitioners.filter(_.state == "CA")
```

### Nested Case Classes

```scala
case class Address(
  street: String,
  city: String,
  state: String,
  zip: String
)

case class PhysicianDetail(
  physID: String,
  name: String,
  address: Address,
  metrics: InfluenceMetrics
)

case class InfluenceMetrics(
  centrality: Double,
  resonance: Double,
  leaderScore: Double
)
```

---

## Pattern Matching

### Match Expressions

```scala
// Pattern match on values
def classifyDecile(decile: Int): String = decile match {
  case d if d >= 9 => "Top Tier"
  case d if d >= 7 => "High Performers"
  case d if d >= 4 => "Core Market"
  case _ => "Low Activity"
}

// Pattern match on case classes
def processReferral(edge: ReferralEdge): String = edge match {
  case ReferralEdge(_, _, count, _) if count > 50 => "Strong"
  case ReferralEdge(_, _, count, _) if count > 10 => "Moderate"
  case _ => "Weak"
}

// Pattern match with Option
def getSpecialtyName(specCode: Option[String]): String = specCode match {
  case Some(code) => lookupSpecialty(code)
  case None => "Unknown"
}
```

### Partial Functions

```scala
// Define partial function for conditional logic
val assignTier: PartialFunction[Int, String] = {
  case score if score >= 90 => "Tier 1"
  case score if score >= 75 => "Tier 2"
  case score if score >= 50 => "Tier 3"
}

// Use with collect
practitioners.collect {
  case p if p.leaderScore > 80 => p.physID
}
```

---

## Options and Error Handling

### Option Type

```scala
// Use Option for nullable values
def findPractitioner(physID: String): Option[Practitioner] = {
  practitioners.find(_.physID == physID)
}

// Pattern matching
findPractitioner("P123") match {
  case Some(pract) => println(s"Found: ${pract.firstName}")
  case None => println("Not found")
}

// getOrElse for defaults
val name = findPractitioner("P123").map(_.firstName).getOrElse("Unknown")

// flatMap to chain Options
val npi = findPractitioner("P123").flatMap(p => Option(p.npiID))
```

### Try for Exception Handling

```scala
import scala.util.{Try, Success, Failure}

// Wrap potentially failing operations
def loadDataSafe(path: String): Try[DataFrame] = Try {
  spark.read.option("header", "true").csv(path)
}

// Pattern match on result
loadDataSafe(filePath) match {
  case Success(df) =>
    println("Loaded successfully")
    df
  case Failure(e) =>
    println(s"Failed: ${e.getMessage}")
    spark.emptyDataFrame
}

// Transform Try
val rowCount = loadDataSafe(filePath).map(_.count()).getOrElse(0L)
```

---

## Implicits

### Implicit Conversions

```scala
// Avoid implicit conversions (use explicit)
// Bad:
implicit def stringToInt(s: String): Int = s.toInt

// Good: Explicit conversion
def stringToInt(s: String): Int = s.toInt
```

### Implicit Parameters

```scala
// Common pattern: Implicit SparkSession
def loadPractitioners(path: String)(implicit spark: SparkSession): DataFrame = {
  spark.read.option("header", "true").csv(path)
}

// Call without explicitly passing spark
implicit val spark: SparkSession = SparkSession.builder().getOrCreate()
val df = loadPractitioners("s3://data/practitioners.csv")
```

### Implicit Classes (Extension Methods)

```scala
// Extend DataFrame with custom methods
implicit class DataFrameExtensions(df: DataFrame) {
  def filterByStates(states: String*): DataFrame = {
    df.filter(col("state").isin(states: _*))
  }

  def selectDistinct(columns: String*): DataFrame = {
    df.select(columns.map(col): _*).distinct()
  }
}

// Usage
dfPractitioners
  .filterByStates("CA", "NY", "TX")
  .selectDistinct("physID", "specCode")
```

---

## Collections

### Seq vs List vs Array

```scala
// Seq: General-purpose (prefer this)
val states: Seq[String] = Seq("CA", "NY", "TX")

// List: Linked list (good for prepending)
val codes: List[String] = "J45.0" :: "J45.20" :: Nil

// Array: Mutable, fixed size (avoid unless needed for interop)
val months: Array[String] = Array("202301", "202302")
```

### Map Operations

```scala
// Create maps
val specMap = Map(
  "207R00000X" -> "Internal Medicine",
  "207RC0000X" -> "Cardiovascular Disease"
)

// Get with default
val specName = specMap.getOrElse("UNKNOWN", "General Practice")

// Transform maps
val reversedMap = specMap.map { case (code, name) => (name, code) }
```

### For Comprehensions

```scala
// For comprehension for nested operations
val result = for {
  state <- Seq("CA", "NY", "TX")
  spec <- Seq("Cardiology", "Neurology")
} yield (state, spec)

// With filtering
val filtered = for {
  pract <- practitioners
  if pract.patientCount > 100
  if pract.state == "CA"
} yield pract.physID

// With Option
def getPractitionerName(physID: String): Option[String] = for {
  pract <- findPractitioner(physID)
  name <- Option(pract.firstName)
} yield name
```

---

## Object-Oriented Patterns

### Companion Objects

```scala
// Class with companion object
case class LeaderScore(
  physID: String,
  score: Double,
  tier: String
)

object LeaderScore {
  // Factory methods
  def apply(physID: String, centrality: Double, activity: Double): LeaderScore = {
    val score = centrality * 0.6 + activity * 0.4
    val tier = if (score >= 80) "Tier 1" else if (score >= 50) "Tier 2" else "Tier 3"
    LeaderScore(physID, score, tier)
  }

  // Constants
  val TIER_1_THRESHOLD = 80.0
  val TIER_2_THRESHOLD = 50.0

  // Utility functions
  def fromRow(row: Row): LeaderScore = {
    LeaderScore(
      row.getAs[String]("physID"),
      row.getAs[Double]("score"),
      row.getAs[String]("tier")
    )
  }
}
```

### Traits for Mixins

```scala
// Define traits
trait Filterable {
  def filterByState(df: DataFrame, states: Seq[String]): DataFrame = {
    df.filter(col("state").isin(states: _*))
  }
}

trait Aggregatable {
  def countByGeog(df: DataFrame): DataFrame = {
    df.groupBy("geog").count()
  }
}

// Mix into object
object PractitionerProcessor extends Filterable with Aggregatable {
  def process(df: DataFrame, states: Seq[String]): DataFrame = {
    val filtered = filterByState(df, states)
    countByGeog(filtered)
  }
}
```

---

## Spark-Specific Scala Patterns

### Column Operations

```scala
import org.apache.spark.sql.functions._

// Column references
df.filter($"state" === "CA")           // $ syntax
df.filter(col("state") === "CA")       // col() function
df.filter('state === "CA")             // Symbol (deprecated)

// Column expressions
df.withColumn("fullName", concat($"firstName", lit(" "), $"lastName"))
df.withColumn("scoreCategory",
  when($"score" >= 90, "Excellent")
  .when($"score" >= 75, "Good")
  .otherwise("Average")
)
```

### UDFs (User-Defined Functions)

```scala
// Define UDF
val calculateTier = udf((score: Double) => {
  if (score >= 80) "Tier 1"
  else if (score >= 50) "Tier 2"
  else "Tier 3"
})

// Use UDF
df.withColumn("tier", calculateTier($"leaderScore"))

// UDF with multiple parameters
val formatName = udf((first: String, last: String, suffix: Option[String]) => {
  suffix.map(s => s"$first $last, $s").getOrElse(s"$first $last")
})

df.withColumn("formattedName", formatName($"firstName", $"lastName", $"suffix"))
```

---

## Code Organization

### Project Structure

```
src/main/scala/
├── common/
│   ├── CommonSchema.scala          # Shared schemas
│   ├── FilterPractitioner.scala    # Shared transformations
│   └── GenerateData.scala
├── {Client}/
│   └── {Indication}/
│       ├── {Client}{Indication}Main.scala         # Entry point
│       ├── {Client}{Indication}Project.scala      # Configuration
│       ├── {Client}{Indication}LoadData.scala     # Data loading
│       ├── {Client}{Indication}GenerateData.scala # Transformations
│       └── {Client}{Indication}Leader.scala       # Business logic
└── util/
    └── LoadUtil.scala              # File I/O utilities
```

### Package Objects

```scala
// common/package.scala
package object common {
  // Package-wide type aliases
  type PhysID = String
  type PatientID = String

  // Package-wide constants
  val DEFAULT_MIN_PATIENTS = 10

  // Package-wide utilities
  def formatMonth(monthID: String): String = {
    s"${monthID.substring(0, 4)}-${monthID.substring(4, 6)}"
  }
}
```

---

## Testing Patterns

### Unit Test Structure

```scala
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.BeforeAndAfter

class LeaderScoringTest extends AnyFunSuite with BeforeAndAfter {
  var spark: SparkSession = _

  before {
    spark = SparkSession.builder()
      .appName("test")
      .master("local[*]")
      .getOrCreate()
  }

  after {
    spark.stop()
  }

  test("calculateLeaderScore should compute weighted scores correctly") {
    import spark.implicits._

    val testData = Seq(
      ("P1", 100.0, 80.0, 200, 0.75),
      ("P2", 50.0, 40.0, 100, 0.50)
    ).toDF("physID", "centrality", "activity", "patientCount", "resonance")

    val result = calculateLeaderScore(testData)

    assert(result.count() == 2)
    val p1Score = result.filter($"physID" === "P1").first().getDouble(result.schema.fieldIndex("leaderScore"))
    assert(p1Score > 50.0)
  }
}
```

---

## Performance Tips

### Avoid Closures with Large Objects

```scala
// Bad: Captures entire object in closure
class DataProcessor(largeConfig: LargeConfigObject) {
  def process(df: DataFrame): DataFrame = {
    df.map(row => transform(row, largeConfig))  // Serializes largeConfig to all executors!
  }
}

// Good: Extract only what you need
class DataProcessor(largeConfig: LargeConfigObject) {
  def process(df: DataFrame): DataFrame = {
    val threshold = largeConfig.threshold  // Extract primitive
    df.map(row => transform(row, threshold))  // Only serializes threshold
  }
}
```

### Broadcast Variables

```scala
// Broadcast small reference data
val specMapBroadcast = spark.sparkContext.broadcast(specMap)

// Use in transformations
df.map(row => {
  val specCode = row.getAs[String]("specCode")
  val specName = specMapBroadcast.value.getOrElse(specCode, "Unknown")
  (row, specName)
})
```

---

## Common Anti-Patterns

### ❌ Collecting Large Datasets

```scala
// Bad
val allData = df.collect()  // Brings everything to driver!
allData.foreach(println)

// Good
df.foreach(row => println(row))  // Distributed execution
```

### ❌ Using Mutable Collections in Transformations

```scala
// Bad
df.map(row => {
  var sum = 0  // Mutable variable
  for (i <- 1 to 10) {
    sum += i
  }
  sum
})

// Good
df.map(row => (1 to 10).sum)  // Immutable
```

### ❌ Inefficient String Concatenation

```scala
// Bad
var result = ""
for (s <- strings) {
  result += s  // Creates new string each time
}

// Good
strings.mkString  // Efficient
```

---

## Style Guidelines

1. **Naming**: camelCase for variables/methods, PascalCase for classes/traits/objects
2. **Line length**: Max 120 characters
3. **Indentation**: 2 spaces
4. **Imports**: Group by source (scala, spark, java, custom)
5. **Documentation**: ScalaDoc for public APIs

```scala
/**
 * Calculate leader scores for practitioners based on multiple metrics.
 *
 * @param dfCentrality DataFrame containing centrality metrics
 * @param dfActivity DataFrame containing activity metrics
 * @param weights Map of metric names to weight coefficients
 * @return DataFrame with calculated leader scores and ranks
 */
def calculateLeaderScore(
  dfCentrality: DataFrame,
  dfActivity: DataFrame,
  weights: Map[String, Double]
): DataFrame = {
  // Implementation
}
```
