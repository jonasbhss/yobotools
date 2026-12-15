package com.awb.dq.core

import java.sql.Timestamp
import java.time.LocalDate
import java.util.UUID

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.storage.StorageLevel
import org.slf4j.LoggerFactory

/**
 * Point d'entrée des runners. Un Validator par runner : il connaît sa couche et son nom.
 *
 *   val v = new Validator(spark, Layer.Silver, "MerchantHolderSilverRunner")
 *   val porteur = v.input("PORTEUR", df, PorteurInputChecks)     // avant calcul
 *   v.output("MERCHANT_HOLDER_SILVER", result, SilverContract)    // après calcul
 *
 * @param trackingTable table Iceberg d'historique (None = mémoire seulement, ex. tests)
 * @param sampleSize    nb max de lignes en anomalie gardées en échantillon par check
 * @param persistInputs met en cache les DataFrames validés (lus par les checks ET par le calcul)
 * @param printSummary  affiche aussi le résumé sur la sortie standard (pratique en local)
 */
final class Validator(
  spark: SparkSession,
  val layer: Layer,
  val runner: String,
  trackingTable: Option[String] = None,
  sampleSize: Int = 20,
  persistInputs: Boolean = true,
  printSummary: Boolean = false,
  val runId: String = UUID.randomUUID().toString,
  val runDate: LocalDate = LocalDate.now()
) {

  private val log       = LoggerFactory.getLogger(getClass)
  private val records   = ArrayBuffer.empty[CheckRecord]
  private val persisted = ArrayBuffer.empty[DataFrame]

  /** Tous les checks exécutés par ce runner (pour les tests ou un rapport final). */
  def history: Seq[CheckRecord] = records.toList

  /** Valide une entrée avant calcul. Renvoie le DataFrame validé (à utiliser pour le calcul). */
  def input(dataset: String, df: DataFrame, suite: CheckSuite): DataFrame =
    validate(Stage.Input, dataset, df, suite, persistInputs)

  /** Valide le résultat avant écriture. Renvoie le DataFrame validé (à écrire). */
  def output(dataset: String, df: DataFrame, suite: CheckSuite): DataFrame =
    validate(Stage.Output, dataset, df, suite, persist = true)

  /** Exécute une suite de checks autonomes (SQL sur des tables, jointures de raw...). */
  def standalone(suite: CheckSuite): Unit =
    validate(Stage.Standalone, suite.name, spark.emptyDataFrame, suite, persist = false)

  /** Libère les caches posés par le Validator. À appeler en fin de runner. */
  def release(): Unit = {
    persisted.foreach(_.unpersist())
    persisted.clear()
  }

  private def validate(stage: Stage, dataset: String, df: DataFrame, suite: CheckSuite, persist: Boolean): DataFrame = {
    require(suite.layer == layer,
      s"La suite ${suite.name} est déclarée pour la couche ${suite.layer.name}, " +
        s"mais le runner $runner tourne en couche ${layer.name}")
    require(suite.stage == stage,
      s"La suite ${suite.name} est déclarée en ${suite.stage.name}, mais appelée en ${stage.name}")
    val names = suite.checks.map(_.name)
    require(names.distinct.size == names.size,
      s"Noms de checks en double dans ${suite.name} : ${names.diff(names.distinct).mkString(", ")}")

    val data =
      if (persist) { val p = df.persist(StorageLevel.MEMORY_AND_DISK); persisted += p; p }
      else df

    // Permet aux SqlCheck de requêter le dataset par son nom
    if (stage != Stage.Standalone) data.createOrReplaceTempView(dataset)

    val ctx = CheckContext(layer, runner, stage, dataset, suite.name, runId, runDate,
      new Timestamp(System.currentTimeMillis()))

    val suiteRecords = CheckRunner.execute(data, suite, ctx, sampleSize)
    records ++= suiteRecords

    val summary = Reporter.summary(ctx, suiteRecords)
    log.info(summary)
    if (printSummary) println(summary)

    trackingTable.foreach(t => TrackingWriter.write(spark, suiteRecords, t))

    val blocking = suiteRecords.filter(_.isBlocking)
    if (blocking.nonEmpty) {
      throw new DataQualityException(
        s"[${layer.name}] $runner - ${stage.name} $dataset : ${blocking.size} check(s) bloquant(s) en échec : " +
          blocking.map(r => s"${r.check_name} (${r.message})").mkString("; "),
        suiteRecords)
    }
    data
  }
}
