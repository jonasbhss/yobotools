package com.awb.dq.core

/** Couche de la plateforme dans laquelle tourne le runner qui exécute le check. */
sealed abstract class Layer(val name: String)
object Layer {
  case object Bronze extends Layer("BRONZE")
  case object Silver extends Layer("SILVER")
  case object Gold   extends Layer("GOLD")
}

/** Moment du contrôle dans le runner. */
sealed abstract class Stage(val name: String)
object Stage {
  /** Avant le calcul : on valide ce qu'on lit. */
  case object Input      extends Stage("INPUT")
  /** Après le calcul, avant écriture : on valide ce qu'on publie. */
  case object Output     extends Stage("OUTPUT")
  /** Check autonome qui lit lui-même ses tables (ex. requête SQL sur des tables raw). */
  case object Standalone extends Stage("STANDALONE")
}

/** Error : bloque le runner si le check échoue. Warning : signalé seulement. */
sealed abstract class Severity(val name: String)
object Severity {
  case object Error   extends Severity("ERROR")
  case object Warning extends Severity("WARNING")
}

/** Passed / Failed : résultat du test. Errored : le check a planté (bug, colonne absente...). */
sealed abstract class Status(val name: String)
object Status {
  case object Passed  extends Status("PASSED")
  case object Failed  extends Status("FAILED")
  case object Errored extends Status("ERRORED")
}
