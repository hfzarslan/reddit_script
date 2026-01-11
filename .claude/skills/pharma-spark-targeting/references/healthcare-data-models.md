# Healthcare Data Models Reference

## Claims Data Overview

Healthcare claims data captures interactions between patients, practitioners, and the healthcare system. Three primary fact tables:

| Table | Content | Key Fields |
|-------|---------|-----------|
| **DxFact** | Diagnosis claims | physID, PatientID, DiagnosisCode, MonthID, ClaimID, PlanID |
| **RxFact** | Prescription claims | physID, PatientID, Brand, Group, MonthID, ClaimID, PlanID |
| **PxFact** | Procedure claims | physID, PatientID, ProcedureCode, MonthID, ClaimID, PlanID |

### Table of Origin Codes

| Code | Meaning | Example Use Case |
|------|---------|------------------|
| **DX** | Diagnosis | Identify patients with specific conditions (ICD-10) |
| **RX** | Prescription | Track medication usage and prescribing patterns |
| **PX** | Procedure | Monitor surgical/procedural interventions |

---

## Practitioner (Physician) Schema

### Core Practitioner Fields

```scala
case class Practitioner(
  physID: String,              // Internal practitioner identifier
  npiID: String,               // National Provider Identifier
  firstName: String,
  middleName: Option[String],
  lastName: String,
  suffix: Option[String],
  address: String,
  city: String,
  state: String,
  zip: String,
  geog: String,                // CBSA code (geographic market)
  specCode: String,            // Specialty code
  specName: String,            // Specialty name
  x: Option[Double],           // Longitude
  y: Option[Double]            // Latitude
)
```

### Extended Physician Detail Schema

Used in output files with analytics results:

```scala
val physicianDetailSchema = StructType(Seq(
  // Identity
  StructField("physID", StringType, nullable = false),
  StructField("npiID", StringType),
  StructField("firstName", StringType),
  StructField("middleName", StringType),
  StructField("lastName", StringType),
  StructField("suffix", StringType),

  // Location
  StructField("address", StringType),
  StructField("city", StringType),
  StructField("state", StringType),
  StructField("zip", StringType),
  StructField("geog", StringType),  // CBSA
  StructField("x", DoubleType),     // Longitude
  StructField("y", DoubleType),     // Latitude

  // Professional
  StructField("specCode", StringType),
  StructField("specName", StringType),

  // Network Metrics
  StructField("centrality", DoubleType),
  StructField("reach", IntegerType),
  StructField("connectionCount", IntegerType),
  StructField("resonance", DoubleType),

  // Activity Metrics
  StructField("patientCount", IntegerType),
  StructField("market_rx", IntegerType),
  StructField("market_decile", IntegerType),
  StructField("mydrug_rx", IntegerType),
  StructField("qx_decile", IntegerType),

  // Referral Metrics (Inbound)
  StructField("inboundAllCount", IntegerType),
  StructField("inboundLocalCount", IntegerType),
  StructField("inboundRegionalCount", IntegerType),
  StructField("inboundNationalCount", IntegerType),

  // Referral Metrics (Outbound)
  StructField("outboundAllCount", IntegerType),
  StructField("outboundLocalCount", IntegerType),
  StructField("outboundRegionalCount", IntegerType),
  StructField("outboundNationalCount", IntegerType),

  // Top Diagnosis Codes (Inbound Referrals)
  StructField("topInboundDx1", StringType),
  StructField("topInboundDx1Pct", DoubleType),
  StructField("topInboundDx2", StringType),
  StructField("topInboundDx2Pct", DoubleType),
  StructField("topInboundDx3", StringType),
  StructField("topInboundDx3Pct", DoubleType),

  // Top Diagnosis Codes (Outbound Referrals)
  StructField("topOutboundDx1", StringType),
  StructField("topOutboundDx1Pct", DoubleType),
  StructField("topOutboundDx2", StringType),
  StructField("topOutboundDx2Pct", DoubleType),
  StructField("topOutboundDx3", StringType),
  StructField("topOutboundDx3Pct", DoubleType),

  // Top Payers
  StructField("topPayer1", StringType),
  StructField("topPayer1Pct", DoubleType),
  StructField("topPayer2", StringType),
  StructField("topPayer2Pct", DoubleType),
  StructField("topPayer3", StringType),
  StructField("topPayer3Pct", DoubleType),
  StructField("topPayer4", StringType),
  StructField("topPayer4Pct", DoubleType),
  StructField("topPayer5", StringType),
  StructField("topPayer5Pct", DoubleType)
))
```

---

## Claims Fact Schemas

### Diagnosis (DxFact) Schema

```scala
val dxSchema = StructType(Seq(
  StructField("physID", StringType, nullable = false),
  StructField("PatientID", StringType, nullable = false),
  StructField("ClaimID", StringType, nullable = false),
  StructField("MonthID", StringType, nullable = false),
  StructField("DiagnosisCode", StringType, nullable = false),
  StructField("PlanID", StringType, nullable = true),
  StructField("specCode", StringType, nullable = true),
  StructField("state", StringType, nullable = true),
  StructField("geog", StringType, nullable = true)
))
```

**Key Fields:**
- `DiagnosisCode`: ICD-10 code (e.g., "J45.20" = Mild intermittent asthma)
- `MonthID`: YYYYMM format (e.g., "202301" = January 2023)
- `PlanID`: Insurance plan identifier

### Prescription (RxFact) Schema

```scala
val rxSchema = StructType(Seq(
  StructField("physID", StringType, nullable = false),
  StructField("PatientID", StringType, nullable = false),
  StructField("ClaimID", StringType, nullable = false),
  StructField("MonthID", StringType, nullable = false),
  StructField("Brand", StringType, nullable = false),      // Brand name (e.g., "DUPIXENT")
  StructField("Group", StringType, nullable = false),      // Drug class/group
  StructField("PlanID", StringType, nullable = true),
  StructField("specCode", StringType, nullable = true),
  StructField("state", StringType, nullable = true),
  StructField("geog", StringType, nullable = true),
  StructField("NDC", StringType, nullable = true)          // National Drug Code
))
```

**Key Fields:**
- `Brand`: Medication brand name
- `Group`: Therapeutic drug class (e.g., "IL-4/IL-13 Inhibitors")
- `NDC`: 11-digit National Drug Code

### Procedure (PxFact) Schema

```scala
val pxSchema = StructType(Seq(
  StructField("physID", StringType, nullable = false),
  StructField("PatientID", StringType, nullable = false),
  StructField("ClaimID", StringType, nullable = false),
  StructField("MonthID", StringType, nullable = false),
  StructField("ProcedureCode", StringType, nullable = false),  // CPT/HCPCS code
  StructField("PlanID", StringType, nullable = true),
  StructField("specCode", StringType, nullable = true),
  StructField("state", StringType, nullable = true),
  StructField("geog", StringType, nullable = true)
))
```

---

## Reference Data Schemas

### Specialty Reference

```scala
val specialtySchema = StructType(Seq(
  StructField("specCode", StringType, nullable = false),
  StructField("specName", StringType, nullable = false),
  StructField("specCategory", StringType, nullable = true)  // Primary care, Specialist, etc.
))
```

**Common Specialty Codes:**
- `207R00000X`: Internal Medicine
- `207RC0000X`: Cardiovascular Disease
- `207RA0000X`: Adolescent Medicine
- `208D00000X`: General Practice
- `2080P0216X`: Pediatric Pulmonology

### Product/Drug Reference

```scala
val productSchema = StructType(Seq(
  StructField("Brand", StringType, nullable = false),
  StructField("Generic", StringType, nullable = false),
  StructField("Group", StringType, nullable = false),
  StructField("NDC", StringType, nullable = true),
  StructField("Strength", StringType, nullable = true),
  StructField("Form", StringType, nullable = true)
))
```

### Plan (Payer) Reference

```scala
val planSchema = StructType(Seq(
  StructField("PlanID", StringType, nullable = false),
  StructField("PlanName", StringType, nullable = false),
  StructField("PlanType", StringType, nullable = true),  // Commercial, Medicare, Medicaid
  StructField("PayerName", StringType, nullable = true)
))
```

---

## Medical Coding Systems

### ICD-10 Diagnosis Codes

**Format:** Letter + 2 digits + optional decimal + 1-2 more digits

**Examples by Therapeutic Area:**

| Therapeutic Area | Example Codes | Meaning |
|------------------|---------------|---------|
| **Respiratory** | J45.0 | Predominantly allergic asthma |
|                 | J45.20 | Mild intermittent asthma |
|                 | J44.0 | COPD with acute lower respiratory infection |
| **Oncology** | C50.911 | Malignant neoplasm of unspecified site of right female breast |
|              | C91.10 | Chronic lymphocytic leukemia of B-cell type not having achieved remission |
| **Neurology** | G20 | Parkinson's disease |
|               | G35 | Multiple sclerosis |
|               | Q85.00 | Neurofibromatosis, unspecified |
| **Immunology** | M05.00 | Felty's syndrome, unspecified site |
|                | M32.10 | Systemic lupus erythematosus, organ or system involvement unspecified |

**Code Structure:**
- Chapter (letter): Disease category (e.g., J = Respiratory)
- Category (3 chars): Specific disease group
- Subcategory (4th char): Clinical detail
- Extension (5th-7th char): Laterality, severity, episode

### NDC (National Drug Code)

**Format:** XXXXX-XXXX-XX (11 digits, 3 segments)

**Segments:**
1. **Labeler** (5 digits): Manufacturer/distributor
2. **Product** (4 digits): Specific drug formulation
3. **Package** (2 digits): Package size/type

**Example:**
- NDC `00024-5910-26` = DUPIXENT 300mg/2mL syringe

### CPT/HCPCS Procedure Codes

**CPT (Current Procedural Terminology):**
- 5-digit numeric codes
- Categories I-III (I = common procedures)

**HCPCS (Healthcare Common Procedure Coding System):**
- Level I = CPT codes
- Level II = Non-physician services (letter + 4 digits)

**Examples:**
- `99213`: Office visit, established patient, 20-29 minutes
- `J0490`: Injection, belimumab, 10mg (BENLYSTA)
- `J3590`: Unclassified biologics

---

## Geographic Identifiers

### CBSA (Core-Based Statistical Area)

**Definition:** Metropolitan/micropolitan statistical area defined by Census Bureau

**Format:** 5-digit numeric code

**Examples:**
- `31080`: Los Angeles-Long Beach-Anaheim, CA
- `35620`: New York-Newark-Jersey City, NY-NJ-PA
- `16980`: Chicago-Naperville-Elgin, IL-IN-WI

**Usage in Code:**
```scala
// Group practitioners by market
df.groupBy("geog")  // CBSA code
  .agg(
    countDistinct("physID").as("practCount"),
    countDistinct("PatientID").as("patientCount")
  )
```

### ZIP Codes

**Format:** 5-digit (ZIP) or 9-digit (ZIP+4)

**Mapping to CBSA:**
```scala
val dfZipToCBSA = spark.read
  .option("header", "true")
  .csv("s3://reference/zip_to_cbsa.csv")

dfPractitioners
  .join(dfZipToCBSA, Seq("zip"), "left")
  .select("physID", "zip", "geog")
```

---

## Network Analysis Data Models

### Referral Edge Schema

```scala
case class ReferralEdge(
  srcPhysID: String,           // Referring practitioner
  tgtPhysID: String,           // Receiving practitioner
  patientCount: Int,           // Number of shared patients
  diagnosisCount: Int,         // Number of unique diagnoses
  referralStrength: Double,    // Weighted connection strength
  geographicType: String       // Local, Regional, National
)
```

### Centrality Metrics Schema

```scala
case class CentralityMetrics(
  physID: String,
  geog: String,
  inboundCentrality: Double,   // Sum of inbound weights
  outboundCentrality: Double,  // Sum of outbound weights
  degreeCentrality: Int,       // Number of connections
  betweenness: Double,         // Optional: bridge metric
  pageRank: Double             // Optional: influence metric
)
```

---

## Activity Metrics Data Models

### RX Activity Schema

```scala
case class RxActivity(
  physID: String,
  monthID: String,
  brand: String,
  rxCount: Int,                // Number of prescriptions
  patientCount: Int,           // Unique patients
  newPatientCount: Int,        // New starts
  totalDaysSupply: Int
)
```

### Decile Ranking Schema

```scala
case class DecileRanking(
  physID: String,
  geog: String,
  metric: String,              // "market_rx", "mydrug_rx", etc.
  value: Int,
  decile: Int,                 // 1-10 (10 = top 10%)
  percentile: Double           // 0.0-1.0
)
```

---

## Patient Journey Schema

```scala
case class PatientJourney(
  patientID: String,
  journeyStart: String,        // First claim month
  journeyEnd: String,          // Last claim month
  totalMonths: Int,
  practitionerCount: Int,      // Number of distinct practitioners
  primaryPhysID: String,       // Most frequent practitioner
  diagnosisCodes: Seq[String], // All diagnosis codes
  medications: Seq[String],    // All medications
  procedures: Seq[String]      // All procedures
)
```

---

## Common Data Patterns

### Time Series Data

```scala
// Monthly activity aggregation
df.groupBy("physID", "monthID", "brand")
  .agg(
    countDistinct("PatientID").as("patientCount"),
    countDistinct("ClaimID").as("claimCount")
  )
  .orderBy("physID", "monthID")
```

### Pivot for Wide Format

```scala
// Convert monthly metrics to wide format (columns per month)
df.groupBy("physID", "brand")
  .pivot("monthID", expectedMonths)  // Provide expected values for optimization
  .agg(sum("rxCount"))
```

### Top-N Aggregations

```scala
// Top 3 diagnosis codes per practitioner
import org.apache.spark.sql.expressions.Window

val w = Window.partitionBy("physID").orderBy(desc("dxCount"))

df.withColumn("rank", row_number().over(w))
  .filter($"rank" <= 3)
  .select("physID", "diagnosisCode", "dxCount", "rank")
```

---

## Data Quality Considerations

### Null Handling

```scala
// Coalesce nulls to defaults
df.withColumn("geog", coalesce($"geog", lit("UNKNOWN")))
  .withColumn("patientCount", coalesce($"patientCount", lit(0)))
```

### Deduplication

```scala
// Remove duplicate claims
df.dropDuplicates("ClaimID")

// Remove duplicate practitioner-patient pairs
df.dropDuplicates("physID", "PatientID")
```

### Validation Checks

```scala
// Ensure valid month format
df.filter($"monthID".rlike("^\\d{6}$"))

// Ensure valid ICD-10 format
df.filter($"DiagnosisCode".rlike("^[A-Z]\\d{2}"))

// Ensure non-negative counts
df.filter($"patientCount" >= 0)
```

---

## Common File Formats

| Format | Use Case | Delimiter |
|--------|----------|-----------|
| **Pipe CSV** | Claims data, interim files | `\|` |
| **Comma CSV** | Reference data, small files | `,` |
| **JSON** | API output, target persons | N/A |
| **Parquet** | Intermediate storage (future) | N/A |

### Loading Different Formats

```scala
// Pipe-delimited
val df = spark.read
  .option("header", "true")
  .option("delimiter", "|")
  .schema(schema)
  .csv(path)

// Comma-delimited
val df = spark.read
  .option("header", "true")
  .option("delimiter", ",")
  .schema(schema)
  .csv(path)

// JSON
val df = spark.read
  .schema(schema)
  .json(path)
```
