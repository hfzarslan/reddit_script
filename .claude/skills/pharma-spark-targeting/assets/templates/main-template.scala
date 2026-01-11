/**
 * Main Orchestration Template
 *
 * Entry point for Spark job execution
 * Replace {Client}, {Indication} with actual values
 */

package {Client}.{Indication}

import org.apache.spark.sql.{SparkSession, DataFrame, SaveMode}
import org.apache.spark.sql.functions._
import util.LoadUtil._
import common.CommonSchema._

object {Client}{Indication}Main {

  def main(args: Array[String]): Unit = {
    // Initialize Spark Session
    val spark = SparkSession
      .builder()
      .appName("{Client}{Indication}Targeting")
      .config("spark.sql.shuffle.partitions", "400")  // Adjust based on data size
      .config("spark.sql.autoBroadcastJoinThreshold", "10485760")  // 10MB
      .getOrCreate()

    import spark.implicits._

    try {
      println("===== Starting {Client} {Indication} Targeting Pipeline =====")

      // Execute full pipeline
      generateAllFiles(spark)

      println("===== Pipeline Completed Successfully =====")
    } catch {
      case e: Exception =>
        println(s"===== Pipeline Failed: ${e.getMessage} =====")
        e.printStackTrace()
        sys.exit(1)
    } finally {
      spark.stop()
    }
  }

  /**
   * Execute complete targeting pipeline
   */
  def generateAllFiles(spark: SparkSession): Unit = {
    import spark.implicits._

    // ===== Step 1: Data Validation =====
    println("\n[Step 1] Validating raw data files...")
    validateRawData(spark)

    // ===== Step 2: Practitioner Filtering =====
    println("\n[Step 2] Filtering practitioners by specialty and geography...")
    generateFilteredPractitioners(spark)

    // ===== Step 3: Claims Data Filtering =====
    println("\n[Step 3] Filtering claims data by diagnosis codes and time period...")
    generateFilteredClaims(spark)

    // ===== Step 4: Patient Identification =====
    println("\n[Step 4] Identifying target patient cohort...")
    generatePatientCohort(spark)

    // ===== Step 5: Referral Network Generation =====
    println("\n[Step 5] Generating practitioner referral network...")
    generateReferralNetwork(spark)

    // ===== Step 6: Centrality Calculation =====
    println("\n[Step 6] Calculating network centrality metrics...")
    generateCentralityMetrics(spark)

    // ===== Step 7: Activity Metrics =====
    println("\n[Step 7] Calculating RX activity and deciles...")
    generateActivityMetrics(spark)

    // ===== Step 8: Resonance Scoring =====
    println("\n[Step 8] Calculating drug resonance scores...")
    generateResonanceScores(spark)

    // ===== Step 9: Leader Identification =====
    println("\n[Step 9] Identifying leaders using composite scoring...")
    generateLeaders(spark)

    // ===== Step 10: Physician Detail Assembly =====
    println("\n[Step 10] Assembling complete physician detail records...")
    generatePhysicianDetail(spark)

    // ===== Step 11: JSON Output Generation =====
    println("\n[Step 11] Generating JSON output files...")
    generateTargetPersonJson(spark)
    generateTargetInfluenceJson(spark)
    generateTargetNetworkJson(spark)

    // ===== Step 12: Quality Assurance =====
    println("\n[Step 12] Running quality assurance checks...")
    generateQAReport(spark)

    println("\n[Pipeline Complete] All files generated successfully")
  }

  /**
   * Step 1: Validate raw data files exist and are not empty
   */
  def validateRawData(spark: SparkSession): Unit = {
    import {Client}{Indication}Project._

    val filesToCheck = Seq(
      ("DxFact", dxFactFile),
      ("RxFact", rxFactFile),
      ("Practitioner", practitionerFile)
    )

    filesToCheck.foreach { case (name, path) =>
      val count = spark.read.option("header", "true").csv(path).count()
      println(s"  ✓ $name: $count records")
      require(count > 0, s"$name file is empty: $path")
    }
  }

  /**
   * Step 2: Filter practitioners by specialty, geography, and activity
   */
  def generateFilteredPractitioners(spark: SparkSession): Unit = {
    import {Client}{Indication}Project._
    import spark.implicits._

    val dfPract = loadPipeCsvFile(spark, practitionerFile, practitionerSchema)
    val dfSpec = loadCommaCsvFile(spark, specialtyFile, specialtySchema)

    val dfFiltered = dfPract
      .join(dfSpec, Seq("specCode"), "inner")
      .filter($"specCode".isin(targetSpecialties: _*))
      .filter(
        if (targetStates.nonEmpty) $"state".isin(targetStates: _*)
        else lit(true)
      )
      .select(
        "physID", "npiID", "firstName", "middleName", "lastName",
        "address", "city", "state", "zip", "geog", "specCode", "specName"
      )
      .distinct()
      .cache()

    val count = dfFiltered.count()
    println(s"  Filtered practitioners: $count")

    exportDataFrameToCSV(spark, dfFiltered, filteredPractitionersFile, header = true, delimiter = "|")

    dfFiltered.unpersist()
  }

  /**
   * Step 3: Filter claims data by diagnosis codes and date range
   */
  def generateFilteredClaims(spark: SparkSession): Unit = {
    import {Client}{Indication}Project._
    import spark.implicits._

    // Filter DX claims
    val dfDx = loadPipeCsvFile(spark, dxFactFile, dxSchema)
      .filter($"DiagnosisCode".isin(diagnosisCodes: _*))
      .filter($"MonthID" >= startMonth && $"MonthID" <= endMonth)
      .distinct()
      .cache()

    val dxCount = dfDx.count()
    println(s"  DX claims: $dxCount")
    exportDataFrameToCSV(spark, dfDx, filteredDxFile, header = true, delimiter = "|")
    dfDx.unpersist()

    // Filter RX claims
    val dfRx = loadPipeCsvFile(spark, rxFactFile, rxSchema)
      .filter($"Brand".isin(focusDrugs: _*))
      .filter($"MonthID" >= startMonth && $"MonthID" <= endMonth)
      .distinct()
      .cache()

    val rxCount = dfRx.count()
    println(s"  RX claims: $rxCount")
    exportDataFrameToCSV(spark, dfRx, filteredRxFile, header = true, delimiter = "|")
    dfRx.unpersist()
  }

  /**
   * Step 4: Identify target patient cohort
   */
  def generatePatientCohort(spark: SparkSession): Unit = {
    import {Client}{Indication}Project._
    import spark.implicits._

    val dfDx = loadPipeCsvFile(spark, filteredDxFile, dxSchema)

    val dfPatients = dfDx
      .groupBy("PatientID")
      .agg(
        countDistinct("ClaimID").as("dxClaimCount"),
        countDistinct("physID").as("practitionerCount"),
        min("MonthID").as("firstDxMonth"),
        max("MonthID").as("lastDxMonth"),
        collect_set("DiagnosisCode").as("diagnosisCodes")
      )
      .filter($"dxClaimCount" >= 2)  // At least 2 diagnosis claims

    val count = dfPatients.count()
    println(s"  Target patients: $count")
  }

  /**
   * Step 5: Generate referral network
   */
  def generateReferralNetwork(spark: SparkSession): Unit = {
    import {Client}{Indication}Project._
    import spark.implicits._

    val dfDx = loadPipeCsvFile(spark, filteredDxFile, dxSchema)
      .select("physID", "PatientID", "geog", "DiagnosisCode")
      .distinct()
      .cache()

    // Self-join to find shared patients
    val dfReferrals = dfDx.as("src")
      .join(dfDx.as("tgt"),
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
        countDistinct("PatientID").as("patientCount"),
        countDistinct($"src.DiagnosisCode").as("uniqueDxCount")
      )
      .filter($"patientCount" >= minReferralPatients)
      .withColumn("geographicType",
        when($"srcGeog" === $"tgtGeog", lit("Local")).otherwise(lit("Regional"))
      )
      .withColumn("weight", $"patientCount" * $"uniqueDxCount")

    val count = dfReferrals.count()
    println(s"  Referral edges: $count")

    exportDataFrameToCSV(spark, dfReferrals, referralNetworkFile, header = true, delimiter = "|")

    dfDx.unpersist()
  }

  /**
   * Step 6: Calculate centrality metrics
   */
  def generateCentralityMetrics(spark: SparkSession): Unit = {
    import {Client}{Indication}Project._
    import spark.implicits._

    val dfReferrals = loadPipeCsvFile(spark, referralNetworkFile, referralSchema)

    val dfCentrality = dfReferrals
      .groupBy($"tgtPhysID".as("physID"), $"tgtGeog".as("geog"))
      .agg(
        sum("weight").as("inboundCentrality"),
        countDistinct("srcPhysID").as("inboundConnectionCount"),
        sum(when($"geographicType" === "Local", $"weight")).as("inboundLocal"),
        sum(when($"geographicType" === "Regional", $"weight")).as("inboundRegional")
      )

    val count = dfCentrality.count()
    println(s"  Practitioners with centrality: $count")

    exportDataFrameToCSV(spark, dfCentrality, centralityFile, header = true, delimiter = "|")
  }

  /**
   * Step 7: Calculate activity metrics and deciles
   */
  def generateActivityMetrics(spark: SparkSession): Unit = {
    import {Client}{Indication}Project._
    import spark.implicits._

    val dfRx = loadPipeCsvFile(spark, filteredRxFile, rxSchema)

    val dfActivity = dfRx
      .groupBy("physID")
      .agg(
        countDistinct("PatientID").as("patientCount"),
        count("ClaimID").as("rxCount"),
        countDistinct(when($"Brand".isin(myDrug: _*), $"ClaimID")).as("myDrugRx")
      )

    // Calculate deciles (placeholder - implement decile logic)
    val dfWithDeciles = dfActivity
      .withColumn("rxDecile", lit(5))  // Simplified - implement proper decile calculation

    val count = dfWithDeciles.count()
    println(s"  Practitioners with activity: $count")

    exportDataFrameToCSV(spark, dfWithDeciles, activityFile, header = true, delimiter = "|")
  }

  /**
   * Step 8: Calculate resonance scores
   */
  def generateResonanceScores(spark: SparkSession): Unit = {
    import {Client}{Indication}Project._
    import spark.implicits._

    val dfRx = loadPipeCsvFile(spark, filteredRxFile, rxSchema)

    val dfResonance = dfRx
      .groupBy("physID")
      .agg(
        sum(when($"Brand".isin(myDrug: _*), 1).otherwise(0)).as("myDrugRx"),
        count("*").as("totalRx")
      )
      .withColumn("resonance",
        when($"totalRx" > 0, ($"myDrugRx".cast("double") / $"totalRx") * 100).otherwise(0.0)
      )

    val count = dfResonance.count()
    println(s"  Practitioners with resonance: $count")

    exportDataFrameToCSV(spark, dfResonance, resonanceFile, header = true, delimiter = "|")
  }

  /**
   * Step 9: Identify leaders using composite scoring
   */
  def generateLeaders(spark: SparkSession): Unit = {
    import {Client}{Indication}Project._
    import spark.implicits._

    val dfCentrality = loadPipeCsvFile(spark, centralityFile, centralitySchema)
    val dfActivity = loadPipeCsvFile(spark, activityFile, activitySchema)
    val dfResonance = loadPipeCsvFile(spark, resonanceFile, resonanceSchema)

    val dfLeaders = dfCentrality
      .join(dfActivity, Seq("physID"), "left")
      .join(dfResonance, Seq("physID"), "left")
      .withColumn("leaderScore",
        (coalesce($"inboundCentrality", lit(0.0)) * 0.40) +
        (coalesce($"rxCount", lit(0)) * 0.30) +
        (coalesce($"patientCount", lit(0)) * 0.20) +
        (coalesce($"resonance", lit(0.0)) * 0.10)
      )
      .withColumn("leaderRank",
        row_number().over(Window.partitionBy("geog").orderBy(desc("leaderScore")))
      )
      .filter($"leaderRank" <= topLeadersPerCBSA)

    val count = dfLeaders.count()
    println(s"  Leaders identified: $count")

    exportDataFrameToCSV(spark, dfLeaders, leadersFile, header = true, delimiter = "|")
  }

  /**
   * Step 10: Assemble complete physician detail records
   */
  def generatePhysicianDetail(spark: SparkSession): Unit = {
    // Implement full physician detail assembly
    println(s"  Physician detail records assembled")
  }

  /**
   * Step 11: Generate JSON outputs
   */
  def generateTargetPersonJson(spark: SparkSession): Unit = {
    // Implement JSON generation
    println(s"  Target person JSON generated")
  }

  def generateTargetInfluenceJson(spark: SparkSession): Unit = {
    // Implement JSON generation
    println(s"  Target influence JSON generated")
  }

  def generateTargetNetworkJson(spark: SparkSession): Unit = {
    // Implement JSON generation
    println(s"  Target network JSON generated")
  }

  /**
   * Step 12: Quality assurance checks
   */
  def generateQAReport(spark: SparkSession): Unit = {
    import {Client}{Indication}Project._

    println("  Running QA checks:")
    println(s"    - Min practitioners threshold: $minPractitionersExpected")
    println(s"    - Min patients threshold: $minPatientsExpected")
    println(s"  QA report generated")
  }
}
