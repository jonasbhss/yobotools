package com.awb.dq.core

import org.apache.spark.sql.{Column, DataFrame}

/**
 * LE CONTRAT. Tout check, écrit par n'importe quel développeur, implémente ce trait.
 *
 * Règles :
 *  - un check ne modifie rien (pas d'écriture) ;
 *  - pas de collect() sur de gros volumes : count, head, agrégats ;
 *  - `name` unique dans sa suite, en MAJUSCULES, stable (clé de l'historique).
 */
trait Check {
  def name: String
  def description: String
  def severity: Severity
  def run(df: DataFrame): CheckResult
}

/**
 * Check ligne à ligne : le développeur écrit seulement `condition`,
 * qui sélectionne les lignes EN ANOMALIE. Aucune ligne => Passed.
 * Attention : une condition qui vaut null n'est pas retenue (utiliser coalesce si besoin).
 */
abstract class RowCheck extends Check {
  def condition: Column

  final override def run(df: DataFrame): CheckResult = {
    val ko = df.filter(condition)
    CheckResult.fromCount(ko.count(), "ligne(s) en anomalie", ko)
  }
}

/** Check sur le DataFrame entier : le développeur écrit `evaluate` => (ok, message). */
abstract class DatasetCheck extends Check {
  def evaluate(df: DataFrame): (Boolean, String)

  final override def run(df: DataFrame): CheckResult = {
    val (ok, message) = evaluate(df)
    if (ok) CheckResult.passed(message) else CheckResult.failed(message)
  }
}

/**
 * Check en SQL : `query` renvoie les lignes EN ANOMALIE. Aucune ligne => Passed.
 * La requête peut lire des tables (raw, jointures...) ou le dataset en cours,
 * que le Validator expose comme vue temporaire sous le nom du dataset.
 */
abstract class SqlCheck extends Check {
  def query: String

  final override def run(df: DataFrame): CheckResult = {
    val ko = df.sparkSession.sql(query)
    CheckResult.fromCount(ko.count(), "ligne(s) renvoyée(s) par la requête", ko)
  }
}
