package com.awb.merchantholder.silver

import java.time.LocalDate

import com.awb.dq.core.{Layer, Validator}
import com.awb.merchantholder.silver.checks._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SparkSession}

/** Runner SILVER : alimente merchant_holder_silver. */
object MerchantHolderSilverRunner {

  val Name = "MerchantHolderSilverRunner"

  /** Calcul pur (sans lecture ni écriture) => testable. */
  def compute(porteur: DataFrame, monetique: DataFrame, runDate: LocalDate): DataFrame = {
    val w = Window.partitionBy("num_carte")
      .orderBy(col("time").desc, col("date_suivi").desc, col("num_cpt").asc)

    val lastPorteur = porteur
      .filter(col("num_carte").isNotNull)
      .withColumn("rn", row_number().over(w))
      .filter(col("rn") === 1)
      .select("num_carte", "num_cpt", "numero_personne_host")

    val operations = monetique
      .groupBy("num_carte")
      .agg(count(lit(1)).as("nb_operations"), sum("montant").as("montant_total"))

    lastPorteur
      .join(operations, Seq("num_carte"), "left")
      .na.fill(0L, Seq("nb_operations"))
      .na.fill(0.0, Seq("montant_total"))
      .withColumn("date_calcul", lit(java.sql.Date.valueOf(runDate)))
  }

  /** Entrées validées -> calcul -> sortie validée. */
  def run(v: Validator, porteurRaw: DataFrame, monetiqueRaw: DataFrame,
          porteurTable: String, monetiqueTable: String): DataFrame = {

    // ① Contrôles d'entrée (le runner s'arrête ici si un check ERROR échoue)
    val porteur   = v.input("PORTEUR",   porteurRaw,   new PorteurInputChecks(v.runDate))
    val monetique = v.input("MONETIQUE", monetiqueRaw, new MonetiqueInputChecks(v.runDate))
    v.standalone(new CoherenceSourcesChecks(porteurTable, monetiqueTable))

    // Calcul
    val silver = compute(porteur, monetique, v.runDate)

    // ② Contrôle de sortie (contrat silver) avant écriture
    v.output("MERCHANT_HOLDER_SILVER", silver, MerchantHolderSilverContract)
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName(Name).enableHiveSupport().getOrCreate()
    val v = new Validator(spark, Layer.Silver, Name, trackingTable = Some("awb_data_quality.dq_check_history"))

    // TODO : adapter les tables et filtrer sur la date/partition pour éviter les scans complets
    val porteurTable   = "awb_raw.mn_porteur"
    val monetiqueTable = "awb_raw.monetique"

    try {
      val silver = run(v,
        spark.sql(s"SELECT * FROM $porteurTable"),
        spark.sql(s"SELECT * FROM $monetiqueTable WHERE date_operation = current_date()"),
        porteurTable, monetiqueTable)

      silver.writeTo("awb_silver.merchant_holder").overwritePartitions()
    } finally {
      v.release()
      spark.stop()
    }
  }
}
