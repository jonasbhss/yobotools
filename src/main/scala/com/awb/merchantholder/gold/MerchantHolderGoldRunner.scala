package com.awb.merchantholder.gold

import java.time.LocalDate

import com.awb.dq.core.{Layer, Validator}
import com.awb.merchantholder.gold.checks.{GoldInputChecks, MerchantHolderGoldContract}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SparkSession}

/** Runner GOLD : agrège merchant_holder_silver par host. */
object MerchantHolderGoldRunner {

  val Name = "MerchantHolderGoldRunner"

  def compute(silver: DataFrame, runDate: LocalDate): DataFrame =
    silver
      .groupBy("numero_personne_host")
      .agg(
        countDistinct("num_carte").as("nb_cartes"),
        countDistinct("num_cpt").as("nb_comptes"),
        sum("nb_operations").as("nb_operations"),
        sum("montant_total").as("montant_total")
      )
      .withColumn("date_calcul", lit(java.sql.Date.valueOf(runDate)))

  def run(v: Validator, silverRaw: DataFrame): DataFrame = {
    // ③ Contrôles d'entrée gold
    val silver = v.input("MERCHANT_HOLDER_SILVER", silverRaw, new GoldInputChecks(v.runDate))
    // Calcul
    val gold = compute(silver, v.runDate)
    // ④ Contrat gold
    v.output("MERCHANT_HOLDER_GOLD", gold, MerchantHolderGoldContract)
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName(Name).enableHiveSupport().getOrCreate()
    val v = new Validator(spark, Layer.Gold, Name, trackingTable = Some("awb_data_quality.dq_check_history"))
    try {
      val gold = run(v, spark.sql("SELECT * FROM awb_silver.merchant_holder WHERE date_calcul = current_date()"))
      gold.writeTo("awb_gold.merchant_holder").overwritePartitions()
    } finally {
      v.release()
      spark.stop()
    }
  }
}
