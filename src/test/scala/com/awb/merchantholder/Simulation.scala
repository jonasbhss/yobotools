package com.awb.merchantholder

import com.awb.dq.core.{DataQualityException, Layer, SparkTestSession, Validator}
import com.awb.merchantholder.TestData._
import com.awb.merchantholder.gold.MerchantHolderGoldRunner
import com.awb.merchantholder.silver.MerchantHolderSilverRunner

/**
 * À lancer depuis IntelliJ (clic droit > Run 'Simulation') pour VOIR ce qui se passe :
 * résumés des checks à chaque étape + historique final sous forme de table.
 * (IntelliJ : cocher "Add dependencies with provided scope to classpath" dans la configuration.)
 */
object Simulation extends SparkTestSession {

  def main(args: Array[String]): Unit = {
    import spark.implicits._

    println("\n############ SCÉNARIO 1 : données propres ############")
    registerRaw(spark, porteurPropre)
    val vSilver = new Validator(spark, Layer.Silver, MerchantHolderSilverRunner.Name, runDate = RunDate, printSummary = true)
    val silver = MerchantHolderSilverRunner.run(vSilver,
      spark.table("raw_porteur"), spark.table("raw_monetique"), "raw_porteur", "raw_monetique")
    println("\n--- Table silver produite ---")
    silver.show(false)

    val vGold = new Validator(spark, Layer.Gold, MerchantHolderGoldRunner.Name, runDate = RunDate, printSummary = true)
    val gold = MerchantHolderGoldRunner.run(vGold, silver)
    println("\n--- Table gold produite ---")
    gold.show(false)

    println("\n--- Historique (ce qui serait écrit dans dq_check_history) ---")
    (vSilver.history ++ vGold.history).toDF()
      .select("layer", "runner", "stage", "dataset", "check_name", "severity", "status", "failed_count", "message")
      .show(100, false)

    println("\n############ SCÉNARIO 2 : carte liée à deux comptes ############")
    registerRaw(spark, porteurCarteEnDouble)
    val v2 = new Validator(spark, Layer.Silver, MerchantHolderSilverRunner.Name, runDate = RunDate, printSummary = true)
    try {
      MerchantHolderSilverRunner.run(v2,
        spark.table("raw_porteur"), spark.table("raw_monetique"), "raw_porteur", "raw_monetique")
    } catch {
      case e: DataQualityException =>
        println(s"\n>>> RUNNER ARRÊTÉ : ${e.getMessage}")
        println(">>> Échantillon des lignes en anomalie :")
        e.records.filter(_.status == "FAILED").foreach(r => println(s"    ${r.check_name} -> ${r.sample}"))
    }

    println("\n############ SCÉNARIO 3 : silver corrompue lue par le gold ############")
    val v3 = new Validator(spark, Layer.Gold, MerchantHolderGoldRunner.Name, runDate = RunDate, printSummary = true)
    try MerchantHolderGoldRunner.run(v3, silverDf(spark, silverCorrompue))
    catch { case e: DataQualityException => println(s"\n>>> RUNNER ARRÊTÉ : ${e.getMessage}") }

    Seq(vSilver, vGold, v2, v3).foreach(_.release())
    spark.stop()
  }
}
