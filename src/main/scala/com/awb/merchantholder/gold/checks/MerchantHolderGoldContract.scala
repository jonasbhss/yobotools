package com.awb.merchantholder.gold.checks

import com.awb.dq.core._
import org.apache.spark.sql.functions.col

/** CONTRAT de la table merchant_holder_gold : vérifié EN SORTIE du calcul GOLD. */
object MerchantHolderGoldContract extends CheckSuite {
  val layer: Layer = Layer.Gold
  val stage: Stage = Stage.Output

  val checks: Seq[Check] = Seq(
    Checks.noDuplicate(Seq("numero_personne_host")),
    Checks.notNull("numero_personne_host"),
    Checks.rows("NB_CARTES_POSITIF", col("nb_cartes") <= 0, description = "au moins une carte par host")
  )
}
