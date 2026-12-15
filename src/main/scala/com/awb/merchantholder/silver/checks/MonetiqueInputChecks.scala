package com.awb.merchantholder.silver.checks

import java.time.LocalDate

import com.awb.dq.core._
import org.apache.spark.sql.functions.col

/** Contrôles de la table monétique, EN ENTRÉE du calcul SILVER. */
final class MonetiqueInputChecks(runDate: LocalDate) extends CheckSuite {
  val layer: Layer = Layer.Silver
  val stage: Stage = Stage.Input

  val checks: Seq[Check] = Seq(
    Checks.columnsExist(Seq("num_carte", "montant", "date_operation")),
    Checks.notNull("num_carte"),
    Checks.freshness("date_operation", runDate),
    // fabrique "rows" : un check en une ligne
    Checks.rows("MONTANT_NEGATIF", col("montant") < 0, Severity.Warning, "pas de montant négatif")
  )
}
