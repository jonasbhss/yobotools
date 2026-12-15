package com.awb.merchantholder.silver.checks

import com.awb.dq.core._
import org.apache.spark.sql.functions.col

/**
 * CONTRAT de la table merchant_holder_silver : vérifié EN SORTIE du calcul SILVER.
 * Les runners GOLD peuvent réutiliser `checks` en entrée (voir GoldInputChecks).
 */
object MerchantHolderSilverContract extends CheckSuite {
  val layer: Layer = Layer.Silver
  val stage: Stage = Stage.Output

  val checks: Seq[Check] = Seq(
    Checks.noDuplicate(Seq("num_carte")),
    Checks.notNull("num_cpt"),
    Checks.notNull("numero_personne_host"),
    Checks.rows("NB_OPERATIONS_POSITIF", col("nb_operations") < 0, description = "nb_operations >= 0")
  )
}
