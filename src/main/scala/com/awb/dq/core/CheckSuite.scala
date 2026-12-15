package com.awb.dq.core

/**
 * Une liste de checks rattachée à UNE couche et UNE étape.
 * C'est ici qu'on déclare "ces checks s'exécutent en entrée du calcul silver",
 * "en sortie du calcul gold", etc. Le Validator refuse une suite appelée ailleurs.
 */
trait CheckSuite {
  def name: String = getClass.getSimpleName.stripSuffix("$")
  def layer: Layer
  def stage: Stage
  def checks: Seq[Check]
}
