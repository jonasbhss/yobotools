package com.awb.merchantholder.silver.checks

import com.awb.dq.core._

/**
 * Checks AUTONOMES de la couche SILVER : ils lisent eux-mêmes les tables raw
 * (jointure de deux tables), indépendamment des DataFrames du runner.
 * Les noms de tables sont des paramètres => testables avec des vues temporaires.
 */
final class CoherenceSourcesChecks(porteurTable: String, monetiqueTable: String) extends CheckSuite {
  val layer: Layer = Layer.Silver
  val stage: Stage = Stage.Standalone

  val checks: Seq[Check] = Seq(
    Checks.sql(
      name        = "CARTE_MONETIQUE_ABSENTE_PORTEUR",
      description = "toute carte vue en monétique existe dans porteur",
      severity    = Severity.Warning,
      query       =
        s"""SELECT DISTINCT m.num_carte
           |FROM $monetiqueTable m
           |LEFT ANTI JOIN $porteurTable p ON m.num_carte = p.num_carte""".stripMargin
    )
  )
}
