# Business Logic Patterns for Pharmaceutical Targeting

## Leader Identification Algorithms

### Multi-Tier Leader Scoring

**Concept:** Identify influential practitioners using weighted composite scores combining network position, clinical activity, and drug affinity.

**Core Formula:**
```
LeaderScore = (w1 × InboundCentrality) + (w2 × RxActivity) + (w3 × PatientCount) + (w4 × Resonance)
```

**Implementation:**

```scala
def calculateLeaderScore(
  dfCentrality: DataFrame,
  dfActivity: DataFrame,
  dfResonance: DataFrame,
  weights: Map[String, Double] = Map(
    "centrality" -> 0.40,
    "rxActivity" -> 0.30,
    "patientCount" -> 0.20,
    "resonance" -> 0.10
  )
): DataFrame = {
  import spark.implicits._

  dfCentrality
    .join(dfActivity, Seq("physID"), "left")
    .join(dfResonance, Seq("physID"), "left")
    .withColumn("leaderScore",
      (coalesce($"inboundCentrality", lit(0.0)) * lit(weights("centrality"))) +
      (coalesce($"rxActivity", lit(0.0)) * lit(weights("rxActivity"))) +
      (coalesce($"patientCount", lit(0)) * lit(weights("patientCount"))) +
      (coalesce($"resonance", lit(0.0)) * lit(weights("resonance")))
    )
    .withColumn("leaderRank",
      row_number().over(Window.partitionBy("geog").orderBy(desc("leaderScore")))
    )
}
```

**Tiered Weighting Strategy:**

```scala
// Expert tier (high specialty focus)
val expertWeights = Map(
  "centrality" -> 0.50,   // Network influence most important
  "rxActivity" -> 0.25,
  "patientCount" -> 0.15,
  "resonance" -> 0.10
)

// Community tier (broader practice)
val communityWeights = Map(
  "centrality" -> 0.30,
  "rxActivity" -> 0.35,   // Activity more important
  "patientCount" -> 0.25,
  "resonance" -> 0.10
)

// Apply tier-specific weights
val dfExperts = dfPractitioners
  .filter($"specCode".isin(expertSpecialties: _*))
  .transform(df => calculateLeaderScore(df, expertWeights))

val dfCommunity = dfPractitioners
  .filter(!$"specCode".isin(expertSpecialties: _*))
  .transform(df => calculateLeaderScore(df, communityWeights))
```

---

## Centrality Calculation

### Inbound Centrality (Weighted Referrals)

**Concept:** Sum of weighted inbound referrals = practitioner's influence in network

```scala
def calculateInboundCentrality(dfReferrals: DataFrame): DataFrame = {
  import spark.implicits._

  dfReferrals
    .groupBy($"tgtPhysID".as("physID"), $"tgtGeog".as("geog"))
    .agg(
      sum("weight").as("inboundCentrality"),
      countDistinct("srcPhysID").as("inboundConnectionCount"),
      sum(when($"geographicType" === "Local", $"weight")).as("inboundLocal"),
      sum(when($"geographicType" === "Regional", $"weight")).as("inboundRegional"),
      sum(when($"geographicType" === "National", $"weight")).as("inboundNational")
    )
}
```

### Referral Weight Calculation

**Formula:** `Weight = PatientCount × DiagnosisDiversity × GeographicFactor`

```scala
def calculateReferralWeights(
  dfPatientFlow: DataFrame,
  geographicWeights: Map[String, Double] = Map(
    "Local" -> 1.0,
    "Regional" -> 1.5,
    "National" -> 2.0
  )
): DataFrame = {
  import spark.implicits._

  dfPatientFlow
    .withColumn("geographicFactor",
      when($"geographicType" === "Local", lit(geographicWeights("Local")))
      .when($"geographicType" === "Regional", lit(geographicWeights("Regional")))
      .when($"geographicType" === "National", lit(geographicWeights("National")))
      .otherwise(lit(1.0))
    )
    .withColumn("weight",
      $"patientCount" * $"uniqueDxCount" * $"geographicFactor"
    )
}
```

---

## Resonance Scoring

### Drug Affinity Resonance

**Concept:** Measure practitioner's alignment with target drugs

**Formula:** `Resonance = (MyDrug_RX / Total_RX) × 100`

```scala
def calculateResonance(
  dfRx: DataFrame,
  myDrugs: Seq[String],
  competitorDrugs: Seq[String]
): DataFrame = {
  import spark.implicits._

  val dfActivity = dfRx
    .groupBy("physID")
    .agg(
      sum(when($"Brand".isin(myDrugs: _*), 1).otherwise(0)).as("myDrugRx"),
      sum(when($"Brand".isin(competitorDrugs: _*), 1).otherwise(0)).as("competitorRx"),
      count("*").as("totalRx")
    )

  dfActivity
    .withColumn("resonance",
      when($"totalRx" > 0,
        ($"myDrugRx".cast("double") / $"totalRx") * 100
      ).otherwise(0.0)
    )
    .withColumn("shareOfVoice",
      when($"myDrugRx" + $"competitorRx" > 0,
        ($"myDrugRx".cast("double") / ($"myDrugRx" + $"competitorRx")) * 100
      ).otherwise(0.0)
    )
}
```

### Multi-Drug Resonance (Portfolio Affinity)

```scala
def calculatePortfolioResonance(
  dfRx: DataFrame,
  drugPortfolio: Map[String, Seq[String]]  // Map("Drug1" -> Seq("BRAND_A", "BRAND_B"), ...)
): DataFrame = {
  import spark.implicits._

  val dfBase = dfRx.groupBy("physID").agg(count("*").as("totalRx"))

  // Calculate per-drug resonance
  val dfDrugResonance = drugPortfolio.foldLeft(dfBase) { case (df, (drugName, brands)) =>
    val rxCount = dfRx
      .filter($"Brand".isin(brands: _*))
      .groupBy("physID")
      .agg(count("*").as(s"${drugName}_rx"))

    df.join(rxCount, Seq("physID"), "left")
      .withColumn(s"${drugName}_resonance",
        when($"totalRx" > 0,
          (coalesce(col(s"${drugName}_rx"), lit(0)).cast("double") / $"totalRx") * 100
        ).otherwise(0.0)
      )
  }

  // Calculate composite resonance
  val resonanceColumns = drugPortfolio.keys.map(d => col(s"${d}_resonance")).toSeq
  dfDrugResonance.withColumn("portfolioResonance",
    resonanceColumns.reduce(_ + _) / lit(drugPortfolio.size)
  )
}
```

---

## Decile Ranking

### Market Activity Deciles

**Concept:** Segment practitioners into 10 groups based on activity levels

```scala
def calculateDeciles(df: DataFrame, metricColumn: String, decileColumn: String = "decile"): DataFrame = {
  import spark.implicits._

  // Calculate percentiles
  val percentiles = df.stat.approxQuantile(metricColumn,
    Array(0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9), 0.01)

  // Assign deciles
  var dfDecile = df
  for (i <- percentiles.indices) {
    dfDecile = if (i == 0) {
      dfDecile.withColumn(decileColumn,
        when(col(metricColumn) <= percentiles(i), lit(1))
      )
    } else {
      dfDecile.withColumn(decileColumn,
        when(col(metricColumn) > percentiles(i-1) && col(metricColumn) <= percentiles(i), lit(i+1))
        .otherwise(col(decileColumn))
      )
    }
  }

  // Handle top decile
  dfDecile.withColumn(decileColumn,
    when(col(metricColumn) > percentiles.last, lit(10))
    .otherwise(col(decileColumn))
  )
}
```

### Stanine-Based Ranking

**Concept:** Non-uniform distribution emphasizing extremes (9-level system)

```scala
def calculateStanine(df: DataFrame, metricColumn: String): DataFrame = {
  import spark.implicits._

  val stanineThresholds = Array(0.04, 0.11, 0.23, 0.40, 0.60, 0.77, 0.89, 0.96)

  val percentiles = df.stat.approxQuantile(metricColumn, stanineThresholds, 0.01)

  var dfStanine = df
  for (i <- percentiles.indices) {
    dfStanine = if (i == 0) {
      dfStanine.withColumn("stanine",
        when(col(metricColumn) <= percentiles(i), lit(1))
      )
    } else {
      dfStanine.withColumn("stanine",
        when(col(metricColumn) > percentiles(i-1) && col(metricColumn) <= percentiles(i), lit(i+1))
        .otherwise(col("stanine"))
      )
    }
  }

  dfStanine.withColumn("stanine",
    when(col(metricColumn) > percentiles.last, lit(9))
    .otherwise(col("stanine"))
  )
}
```

---

## Referral Network Generation

### Patient Flow Referral Patterns

**Concept:** Two practitioners share a patient = referral relationship

```scala
def generateReferralNetwork(
  dfDx: DataFrame,
  minSharedPatients: Int = 3
): DataFrame = {
  import spark.implicits._

  // Get practitioner-patient pairs
  val dfPractPatient = dfDx
    .select("physID", "PatientID", "geog", "DiagnosisCode")
    .distinct()

  // Self-join to find shared patients
  val dfReferrals = dfPractPatient.as("src")
    .join(dfPractPatient.as("tgt"),
      $"src.PatientID" === $"tgt.PatientID" &&
      $"src.physID" =!= $"tgt.physID"
    )
    .groupBy(
      $"src.physID".as("srcPhysID"),
      $"src.geog".as("srcGeog"),
      $"tgt.physID".as("tgtPhysID"),
      $"tgt.geog".as("tgtGeog")
    )
    .agg(
      countDistinct($"src.PatientID").as("patientCount"),
      countDistinct($"src.DiagnosisCode").as("uniqueDxCount")
    )
    .filter($"patientCount" >= minSharedPatients)

  // Classify geographic type
  dfReferrals.withColumn("geographicType",
    when($"srcGeog" === $"tgtGeog", lit("Local"))
    .when($"srcGeog" =!= $"tgtGeog", lit("Regional"))
    .otherwise(lit("Unknown"))
  )
}
```

### Directional Referral Detection

**Concept:** Determine referral direction based on specialty hierarchy

```scala
def identifyReferralDirection(
  dfReferrals: DataFrame,
  dfPractitioners: DataFrame,
  primaryCareSpecs: Seq[String],
  specialistSpecs: Seq[String]
): DataFrame = {
  import spark.implicits._

  val dfSrc = dfPractitioners
    .select($"physID".as("srcPhysID"), $"specCode".as("srcSpecCode"))

  val dfTgt = dfPractitioners
    .select($"physID".as("tgtPhysID"), $"specCode".as("tgtSpecCode"))

  dfReferrals
    .join(dfSrc, Seq("srcPhysID"))
    .join(dfTgt, Seq("tgtPhysID"))
    .withColumn("referralDirection",
      when($"srcSpecCode".isin(primaryCareSpecs: _*) &&
           $"tgtSpecCode".isin(specialistSpecs: _*), lit("PC_to_Specialist"))
      .when($"srcSpecCode".isin(specialistSpecs: _*) &&
           $"tgtSpecCode".isin(primaryCareSpecs: _*), lit("Specialist_to_PC"))
      .when($"srcSpecCode".isin(specialistSpecs: _*) &&
           $"tgtSpecCode".isin(specialistSpecs: _*), lit("Specialist_to_Specialist"))
      .otherwise(lit("Unknown"))
    )
}
```

---

## Patient Identification

### Diagnosis-Based Cohort Selection

```scala
def identifyPatientCohort(
  dfDx: DataFrame,
  targetDiagnosisCodes: Seq[String],
  minClaimCount: Int = 2,
  lookbackMonths: Int = 12
): DataFrame = {
  import spark.implicits._

  dfDx
    .filter($"DiagnosisCode".isin(targetDiagnosisCodes: _*))
    .groupBy("PatientID")
    .agg(
      countDistinct("ClaimID").as("dxClaimCount"),
      min("MonthID").as("firstDxMonth"),
      max("MonthID").as("lastDxMonth"),
      collect_set("DiagnosisCode").as("diagnosisCodes")
    )
    .filter($"dxClaimCount" >= minClaimCount)
    .filter(months_between(
      to_date($"lastDxMonth", "yyyyMM"),
      to_date($"firstDxMonth", "yyyyMM")
    ) <= lookbackMonths)
}
```

### Treatment Naive Patient Identification

```scala
def identifyNaivePatients(
  dfRx: DataFrame,
  targetDrugs: Seq[String],
  priorExposureMonths: Int = 6
): DataFrame = {
  import spark.implicits._

  val currentPeriodStart = "202301"

  // Patients with current exposure
  val dfCurrentPatients = dfRx
    .filter($"Brand".isin(targetDrugs: _*))
    .filter($"MonthID" >= currentPeriodStart)
    .select("PatientID")
    .distinct()

  // Patients with prior exposure
  val dfPriorPatients = dfRx
    .filter($"Brand".isin(targetDrugs: _*))
    .filter($"MonthID" < currentPeriodStart)
    .select("PatientID")
    .distinct()

  // Naive = current but not prior
  dfCurrentPatients.join(dfPriorPatients, Seq("PatientID"), "left_anti")
}
```

---

## Activity Metrics

### Monthly Rx Activity Matrix

```scala
def generateActivityMatrix(
  dfRx: DataFrame,
  drugGroups: Seq[String],
  monthRange: Seq[String]
): DataFrame = {
  import spark.implicits._

  // Aggregate by practitioner, month, drug group
  val dfActivity = dfRx
    .filter($"Group".isin(drugGroups: _*))
    .filter($"MonthID".isin(monthRange: _*))
    .groupBy("physID", "MonthID", "Group")
    .agg(
      countDistinct("PatientID").as("patientCount"),
      count("ClaimID").as("rxCount")
    )

  // Pivot to wide format (months as columns)
  dfActivity
    .groupBy("physID", "Group")
    .pivot("MonthID", monthRange)
    .agg(sum("rxCount"))
    .na.fill(0)  // Fill nulls with 0
}
```

### Trending Analysis

```scala
def calculateTrends(
  dfActivity: DataFrame,
  metricColumn: String,
  periodColumn: String = "MonthID"
): DataFrame = {
  import spark.implicits._

  val w = Window.partitionBy("physID").orderBy(periodColumn)

  dfActivity
    .withColumn("prevValue", lag(col(metricColumn), 1).over(w))
    .withColumn("growthRate",
      when($"prevValue" > 0,
        (($"${metricColumn}" - $"prevValue") / $"prevValue") * 100
      ).otherwise(null)
    )
    .withColumn("movingAvg3",
      avg(col(metricColumn)).over(w.rowsBetween(-2, 0))
    )
}
```

---

## Geographic Aggregation

### CBSA-Level Rollup

```scala
def aggregateByCBSA(
  dfPractitioners: DataFrame,
  metrics: Seq[String]
): DataFrame = {
  import spark.implicits._

  val aggExpressions = metrics.map { metric =>
    sum(col(metric)).as(s"total_${metric}")
  } ++ metrics.map { metric =>
    avg(col(metric)).as(s"avg_${metric}")
  }

  dfPractitioners
    .groupBy("geog")  // CBSA code
    .agg(
      count("physID").as("practitionerCount"),
      aggExpressions: _*
    )
}
```

---

## Payer Mix Analysis

### Top Payers by Practitioner

```scala
def calculateTopPayers(dfClaims: DataFrame, topN: Int = 5): DataFrame = {
  import spark.implicits._

  val w = Window.partitionBy("physID").orderBy(desc("claimCount"))

  dfClaims
    .groupBy("physID", "PlanID")
    .agg(countDistinct("ClaimID").as("claimCount"))
    .withColumn("rank", row_number().over(w))
    .filter($"rank" <= topN)
    .groupBy("physID")
    .agg(
      collect_list(struct($"rank", $"PlanID", $"claimCount")).as("topPayers")
    )
}
```

---

## Output Generation Patterns

### JSON Target Person Generation

```scala
def generateTargetPersonJson(
  dfPhysicians: DataFrame,
  dfInfluence: DataFrame,
  dfNetwork: DataFrame
): DataFrame = {
  import spark.implicits._

  dfPhysicians
    .join(dfInfluence, Seq("physID"), "left")
    .join(dfNetwork, Seq("physID"), "left")
    .select(
      to_json(struct(
        $"physID",
        $"npiID",
        $"firstName",
        $"lastName",
        struct(
          $"centrality",
          $"leaderScore",
          $"resonance"
        ).as("influence"),
        struct(
          $"inboundCount",
          $"outboundCount"
        ).as("network"),
        $"geog"
      )).as("json")
    )
}
```

This reference provides battle-tested algorithms from the codebase for pharmaceutical targeting use cases.
