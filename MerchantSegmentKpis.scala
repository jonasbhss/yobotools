package com.awb.merchantholder.kpi

import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{Column, DataFrame}

/**
 * Merchant KPIs per segment, built on top of the EXISTING client flags.
 *
 * Expected input (your client flags function), one row per merchant x client:
 *   merchantid, clientid,
 *   merchant_city, city_confidence, mcc, secteur,              merchant attributes (constant per merchant)
 *   segment_cmc, segment_age, sexe,                            client segments, already computed and labelled
 *   nbtx_12m, revenue_12m,                                     12-month totals of the client at the merchant
 *   is_foreign, is_regular, is_inactive, is_loyal, is_new      indicators as 0 / 1
 * Adapt the names in Columns below if yours differ.
 *
 * Output grain: merchant x segment_cmc x segment_age x sexe (the finest level only, no subtotals).
 *   - KPI columns are additive            -> Oracle: SUM, ratios computed after the sums
 *   - merchant attributes are repeated    -> Oracle: MAX or GROUP BY, never SUM
 */
object MerchantSegmentKpis {

  object Columns {
    val Merchant   = "merchantid"
    val Segments   = Seq("segment_cmc", "segment_age", "sexe")          // order = order of the output columns
    val Attributes = Seq("merchant_city", "city_confidence", "mcc", "secteur")
    val NbTx       = "nbtx_12m"
    val Revenue    = "revenue_12m"
  }

  val Unknown = "NON_RENSEIGNE"

  val KpiColumns: Seq[String] = Seq("nbUniqueClients", "nbTransactions", "totalRevenue", "nbForeignClients",
    "foreignClientsRevenue", "nbRegularClients", "nbInactiveClients", "nbLoyalClients", "nbNewClients")

  /** Unknown segment -> NON_RENSEIGNE, so that the client is kept and merchant totals stay exact. */
  def fillUnknownSegments(flags: DataFrame, segments: Seq[String] = Columns.Segments): DataFrame =
    segments.foldLeft(flags) { (df, c) =>
      val t = trim(col(c).cast("string"))
      df.withColumn(c, when(t.isNull || t === "", lit(Unknown)).otherwise(t))
    }

  /** Sums the client indicators for any set of keys. One input row = one client of one merchant. */
  def aggregate(flags: DataFrame, keys: Seq[String]): DataFrame =
    flags
      .groupBy(keys.map(col): _*)
      .agg(
        count(lit(1)).as("nbUniqueClients"),
        sum(Columns.NbTx).as("nbTransactions"),
        sum(Columns.Revenue).as("totalRevenue"),
        sum("is_foreign").as("nbForeignClients"),
        sum(when(col("is_foreign") === 1, col(Columns.Revenue)).otherwise(lit(0))).as("foreignClientsRevenue"),
        sum("is_regular").as("nbRegularClients"),
        sum("is_inactive").as("nbInactiveClients"),
        sum("is_loyal").as("nbLoyalClients"),
        sum("is_new").as("nbNewClients"))

  /**
   * Merchant level: total transactions, P95, isTopFive, topFiveRank (one row per merchant).
   * @param topPartition None = global P95 ; Some("secteur") = P95 and rank per sector
   */
  def merchantRanking(flags: DataFrame, topPercentile: Double = 0.95, topPartition: Option[String] = None): DataFrame = {
    val totals = flags
      .groupBy(Columns.Merchant, "secteur")
      .agg(sum(Columns.NbTx).as("nbTransactionsCommercant"))

    val p95 = expr(s"percentile_approx(nbTransactionsCommercant, $topPercentile)").as("p95NbTransactions")
    val withThreshold = topPartition match {
      case Some(p) => totals.join(broadcast(totals.groupBy(p).agg(p95)), Seq(p), "left")
      case None    => totals.crossJoin(broadcast(totals.agg(p95)))
    }

    val isTop      = col("nbTransactionsCommercant") > col("p95NbTransactions")
    val rankWindow = Window.partitionBy(topPartition.toSeq.map(col): _*).orderBy(col("nbTransactionsCommercant").desc)

    withThreshold
      .withColumn("isTopFive", isTop)
      .withColumn("topFiveRank", when(isTop, rank().over(rankWindow)))
      .select(Columns.Merchant, "nbTransactionsCommercant", "p95NbTransactions", "isTopFive", "topFiveRank")
  }

  /**
   * FINAL TABLE: one row per merchant x segment_cmc x segment_age x sexe,
   * with the merchant attributes and ranking repeated on every row of the merchant.
   *
   * @param clientFlags output of your client flags function (with segments)
   * @param month       computation month, yyyyMM
   */
  def compute(clientFlags: DataFrame, month: String,
              topPercentile: Double = 0.95, topPartition: Option[String] = None): DataFrame = {
    val flags   = fillUnknownSegments(clientFlags).cache()
    val ranking = merchantRanking(flags, topPercentile, topPartition)

    // attributes are constant per merchant: putting them in the keys does not split the rows
    val keys = Seq(Columns.Merchant) ++ Columns.Attributes ++ Columns.Segments

    aggregate(flags, keys)
      .join(ranking, Seq(Columns.Merchant))
      .withColumn("computationMonth", lit(month))
      .select(
        (Seq("computationMonth", Columns.Merchant) ++ Columns.Segments ++ Columns.Attributes ++
          Seq("nbTransactionsCommercant", "p95NbTransactions", "isTopFive", "topFiveRank") ++ KpiColumns).map(col): _*)
  }

  /**
   * Control before writing / exporting: for each merchant, the sum of its segment rows
   * must equal the merchant totals computed directly from the flags. Returns the merchants in error (expected: none).
   */
  def reconciliation(finalTable: DataFrame, clientFlags: DataFrame): DataFrame = {
    val fromSegments = finalTable.groupBy(Columns.Merchant)
      .agg(sum("nbUniqueClients").as("seg_clients"), sum("nbTransactions").as("seg_tx"), sum("totalRevenue").as("seg_ca"))
    val direct = aggregate(clientFlags, Seq(Columns.Merchant))
      .select(col(Columns.Merchant), col("nbUniqueClients").as("dir_clients"),
              col("nbTransactions").as("dir_tx"), col("totalRevenue").as("dir_ca"))

    fromSegments.join(direct, Seq(Columns.Merchant), "full_outer")
      .filter(!(col("seg_clients") <=> col("dir_clients")) || !(col("seg_tx") <=> col("dir_tx")) || !(col("seg_ca") <=> col("dir_ca")))
  }
}
