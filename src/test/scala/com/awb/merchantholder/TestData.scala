package com.awb.merchantholder

import java.sql.{Date, Timestamp}
import java.time.LocalDate

import org.apache.spark.sql.{DataFrame, SparkSession}

/** Jeux de données simulés pour comprendre les scénarios silver / gold. */
object TestData {

  final case class Porteur(num_carte: String, num_cpt: String, numero_personne_host: String,
                           time: Timestamp, date_suivi: Date)

  final case class Monetique(num_carte: String, montant: Double, date_operation: Date)

  final case class Silver(num_carte: String, num_cpt: String, numero_personne_host: String,
                          nb_operations: Long, montant_total: Double, date_calcul: Date)

  val RunDate: LocalDate = LocalDate.of(2026, 12, 11)

  private def ts(s: String) = Timestamp.valueOf(s)
  private def d(s: String)  = Date.valueOf(s)

  /** Données propres : la carte 4111 a une ancienne version (C0/H0) et une dernière version (C1/H1). */
  val porteurPropre: Seq[Porteur] = Seq(
    Porteur("4111111111111111", "C1", "H1", ts("2026-12-11 10:00:00"), d("2026-12-11")),
    Porteur("4111111111111111", "C0", "H0", ts("2026-12-10 10:00:00"), d("2026-12-10")),
    Porteur("4222222222222222", "C2", "H1", ts("2026-12-11 09:00:00"), d("2026-12-11")),
    Porteur("4333333333333333", "C3", "H2", ts("2026-12-11 08:00:00"), d("2026-12-11"))
  )

  /** Ajoute la carte 4444 avec DEUX comptes/hosts sur la même dernière version => anomalie bloquante. */
  val porteurCarteEnDouble: Seq[Porteur] = porteurPropre ++ Seq(
    Porteur("4444444444444444", "C4", "H3", ts("2026-12-11 07:00:00"), d("2026-12-11")),
    Porteur("4444444444444444", "C5", "H4", ts("2026-12-11 07:00:00"), d("2026-12-11"))
  )

  /** 4999 n'existe pas dans porteur => warning de cohérence (non bloquant). */
  val monetique: Seq[Monetique] = Seq(
    Monetique("4111111111111111", 120.0, d("2026-12-11")),
    Monetique("4111111111111111", 30.5,  d("2026-12-11")),
    Monetique("4222222222222222", 75.0,  d("2026-12-11")),
    Monetique("4999999999999999", 10.0,  d("2026-12-11"))
  )

  /** Une table silver corrompue (carte en double) donnée au runner gold. */
  val silverCorrompue: Seq[Silver] = Seq(
    Silver("4111111111111111", "C1", "H1", 2, 150.5, d("2026-12-11")),
    Silver("4111111111111111", "C9", "H1", 1, 10.0,  d("2026-12-11")),
    Silver("4333333333333333", "C3", "H2", 0, 0.0,   d("2026-12-11"))
  )

  /** Enregistre les données comme vues "raw_porteur" et "raw_monetique" (simulent les tables raw). */
  def registerRaw(spark: SparkSession, porteur: Seq[Porteur], monetiqueRows: Seq[Monetique] = monetique): Unit = {
    spark.createDataFrame(porteur).createOrReplaceTempView("raw_porteur")
    spark.createDataFrame(monetiqueRows).createOrReplaceTempView("raw_monetique")
  }

  def silverDf(spark: SparkSession, rows: Seq[Silver]): DataFrame = spark.createDataFrame(rows)
}
