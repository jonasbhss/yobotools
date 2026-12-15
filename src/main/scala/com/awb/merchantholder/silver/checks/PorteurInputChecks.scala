package com.awb.merchantholder.silver.checks

import java.time.LocalDate

import com.awb.dq.core._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{Column, DataFrame}

/**
 * Contrôles de la table porteur, EN ENTRÉE du calcul SILVER.
 * Montre les 4 façons d'écrire un check : prêt à l'emploi, RowCheck, Check libre, fabrique.
 */
final class PorteurInputChecks(runDate: LocalDate) extends CheckSuite {
  val layer: Layer = Layer.Silver
  val stage: Stage = Stage.Input

  val checks: Seq[Check] = Seq(
    // 1. Prêts à l'emploi (placer columnsExist en premier : les suivants en dépendent)
    Checks.columnsExist(Seq("num_carte", "num_cpt", "numero_personne_host", "time", "date_suivi")),
    Checks.notEmpty(),
    Checks.notNull("num_carte"),
    Checks.freshness("time", runDate, Severity.Warning),

    // 2. RowCheck écrit par le développeur
    CarteFormat,

    // 3. Check libre écrit par le développeur
    CarteDerniereVersionUnique
  )
}

/** RowCheck : on écrit seulement la condition qui repère les lignes en anomalie. */
object CarteFormat extends RowCheck {
  val name               = "CARTE_FORMAT"
  val description        = "num_carte = 16 chiffres, éventuellement précédés de 00"
  val severity: Severity = Severity.Warning
  def condition: Column  = col("num_carte").isNotNull && !col("num_carte").rlike("^(00)?[0-9]{16}$")
}

/** Check libre : dans sa dernière version (time, date_suivi), une carte a un seul compte et un seul host. */
object CarteDerniereVersionUnique extends Check {
  val name               = "CARTE_DERNIERE_VERSION_UNIQUE"
  val description        = "dans sa dernière version, une carte est liée à un seul compte et un seul host"
  val severity: Severity = Severity.Error

  def run(df: DataFrame): CheckResult = {
    val w = Window.partitionBy("num_carte").orderBy(col("time").desc, col("date_suivi").desc)
    val ko = df
      .filter(col("num_carte").isNotNull)
      .withColumn("rk", rank().over(w))
      .filter(col("rk") === 1)
      .groupBy("num_carte")
      .agg(
        countDistinct("num_cpt").as("nb_comptes"),
        countDistinct("numero_personne_host").as("nb_hosts"),
        collect_set("num_cpt").as("comptes"),
        collect_set("numero_personne_host").as("hosts")
      )
      .filter(col("nb_comptes") > 1 || col("nb_hosts") > 1)

    CheckResult.fromCount(ko.count(), "carte(s) liée(s) à plusieurs comptes/hosts", ko)
  }
}
