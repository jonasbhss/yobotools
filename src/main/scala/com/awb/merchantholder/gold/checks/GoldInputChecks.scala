package com.awb.merchantholder.gold.checks

import java.time.LocalDate

import com.awb.dq.core._
import com.awb.merchantholder.silver.checks.MerchantHolderSilverContract

/**
 * Contrôles de merchant_holder_silver EN ENTRÉE du calcul GOLD.
 * Réutilise le contrat silver (mêmes checks) + ce dont le gold a besoin en plus.
 * La suite est bien déclarée en couche GOLD : l'historique dira "vérifié par le gold".
 */
final class GoldInputChecks(runDate: LocalDate) extends CheckSuite {
  val layer: Layer = Layer.Gold
  val stage: Stage = Stage.Input

  val checks: Seq[Check] = MerchantHolderSilverContract.checks ++ Seq(
    Checks.freshness("date_calcul", runDate),
    Checks.minRows(1)
  )
}
