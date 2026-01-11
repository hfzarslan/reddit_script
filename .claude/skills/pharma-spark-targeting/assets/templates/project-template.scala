/**
 * Project Configuration Template
 *
 * Replace {Client}, {Indication}, {Project}, {Quarter} with actual values
 * Example: GSK, Asthma, GSK-Asthma-Q12024, 2024Q1
 */

package {Client}.{Indication}

object {Client}{Indication}Project {

  // ===== AWS S3 Paths =====
  val AWS_DATA = "s3://targettest/Projects/{Client}/{Project}/{Quarter}/Data/"
  val AWS_INTERIM = "s3://targettest/Projects/{Client}/{Project}/{Quarter}/Interim/"
  val AWS_RESULT = "s3://targettest/Projects/{Client}/{Project}/{Quarter}/Results/"
  val AWS_RAW = "s3://targettest/RawData/"

  // ===== Time Period =====
  val startMonth = "202301"  // YYYYMM format
  val endMonth = "202312"
  val quarters = Seq("2023Q1", "2023Q2", "2023Q3", "2023Q4")

  // ===== Geographic Scope =====
  val targetStates = Seq("CA", "NY", "TX", "FL", "IL")  // Empty = all states
  val cbsaList = Seq()  // Empty = all CBSAs

  // ===== Clinical Filters =====

  // ICD-10 Diagnosis Codes (indication-specific)
  val diagnosisCodes = Seq(
    "J45.0",    // Predominantly allergic asthma
    "J45.20",   // Mild intermittent asthma
    "J45.30",   // Mild persistent asthma
    "J45.40",   // Moderate persistent asthma
    "J45.50"    // Severe persistent asthma
  )

  // Procedure Codes (if applicable)
  val procedureCodes = Seq(
    "94060",    // Spirometry
    "94010"     // Pulmonary function test
  )

  // ===== Drug/Product Configuration =====

  // Focus drugs (all drugs of interest)
  val focusDrugs = Seq(
    "DUPIXENT",
    "TRELEGY",
    "NUCALA",
    "FASENRA"
  )

  // My drug (client's primary product)
  val myDrug = Seq("DUPIXENT")

  // Competitor drugs
  val competitorDrugs = Seq(
    "NUCALA",
    "FASENRA",
    "XOLAIR",
    "CINQAIR"
  )

  // Drug resonance configuration (drug name -> brand list)
  val resonanceDrugList = Seq(
    ("DUPIXENT", "DUPIXENT"),
    ("TRELEGY", "TRELEGY"),
    ("NUCALA", "NUCALA")
  )

  // ===== Practitioner Filters =====

  // Target specialty codes
  val targetSpecialties = Seq(
    "207RA0001X",  // Allergy & Immunology
    "207RC0000X",  // Cardiovascular Disease
    "207RP1001X",  // Pulmonary Disease
    "2080P0216X"   // Pediatric Pulmonology
  )

  // Expert specialties (for tiered leader scoring)
  val expertSpecialties = Seq(
    "207RA0001X",  // Allergy & Immunology
    "2080P0216X"   // Pediatric Pulmonology
  )

  // ===== Referral Network Configuration =====

  // Minimum shared patients for referral edge
  val minReferralPatients = 3

  // Geographic thresholds (miles) for referral classification
  val localThresholdMiles = 25.0
  val regionalThresholdMiles = 100.0

  // ===== Leader Scoring Weights =====

  // Expert tier weights
  val expertWeights = Map(
    "centrality" -> 0.50,
    "rxActivity" -> 0.25,
    "patientCount" -> 0.15,
    "resonance" -> 0.10
  )

  // Community tier weights
  val communityWeights = Map(
    "centrality" -> 0.30,
    "rxActivity" -> 0.35,
    "patientCount" -> 0.25,
    "resonance" -> 0.10
  )

  // Top N leaders per CBSA
  val topLeadersPerCBSA = 25

  // ===== File Paths =====

  // Input raw data files
  val dxFactFile = s"${AWS_RAW}DxFact/dx_fact_${endMonth}.csv"
  val rxFactFile = s"${AWS_RAW}RxFact/rx_fact_${endMonth}.csv"
  val pxFactFile = s"${AWS_RAW}PxFact/px_fact_${endMonth}.csv"
  val practitionerFile = s"${AWS_RAW}Practitioner/practitioner_master.csv"
  val specialtyFile = s"${AWS_RAW}Reference/specialty_codes.csv"
  val productFile = s"${AWS_RAW}Reference/product_catalog.csv"
  val planFile = s"${AWS_RAW}Reference/plan_master.csv"

  // Interim files
  val filteredPractitionersFile = s"${AWS_INTERIM}filtered_practitioners.csv"
  val filteredDxFile = s"${AWS_INTERIM}dx_filtered.csv"
  val filteredRxFile = s"${AWS_INTERIM}rx_filtered.csv"
  val filteredPxFile = s"${AWS_INTERIM}px_filtered.csv"
  val referralNetworkFile = s"${AWS_INTERIM}referral_network.csv"
  val centralityFile = s"${AWS_INTERIM}centrality_metrics.csv"
  val activityFile = s"${AWS_INTERIM}activity_metrics.csv"
  val resonanceFile = s"${AWS_INTERIM}resonance_scores.csv"

  // Output files
  val physicianDetailFile = s"${AWS_RESULT}physician_detail.csv"
  val leadersFile = s"${AWS_RESULT}leaders.csv"
  val targetPersonJsonFile = s"${AWS_RESULT}target_persons.json"
  val targetInfluenceJsonFile = s"${AWS_RESULT}target_influence.json"
  val targetNetworkJsonFile = s"${AWS_RESULT}target_network.json"
  val qaReportFile = s"${AWS_RESULT}qa_report.csv"

  // ===== Configuration Files =====
  val territoryFile = s"${AWS_DATA}territory_assignments.csv"  // If available
  val speakerListFile = s"${AWS_DATA}speaker_list.csv"  // If available

  // ===== Quality Assurance Thresholds =====
  val minPractitionersExpected = 1000
  val minPatientsExpected = 5000
  val maxNullPercentAllowed = 0.05  // 5%
}
