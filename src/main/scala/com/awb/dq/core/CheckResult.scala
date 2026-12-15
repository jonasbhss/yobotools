package com.awb.dq.core

import org.apache.spark.sql.DataFrame

/**
 * Ce que tout check doit rendre.
 *
 * @param message     explication courte avec le chiffre, ex. "82 carte(s) en anomalie"
 * @param failedCount nombre de lignes / clés en anomalie (0 si non applicable)
 * @param failedRows  lignes en anomalie, si le check peut les fournir (un échantillon est tracé)
 */
final case class CheckResult(
  status: Status,
  message: String,
  failedCount: Long = 0L,
  failedRows: Option[DataFrame] = None
)

object CheckResult {
  def passed(message: String): CheckResult = CheckResult(Status.Passed, message)

  def failed(message: String, failedCount: Long = 0L, failedRows: Option[DataFrame] = None): CheckResult =
    CheckResult(Status.Failed, message, failedCount, failedRows)

  /** Raccourci : 0 élément en anomalie => Passed, sinon Failed avec les lignes. */
  def fromCount(n: Long, what: String, rows: DataFrame): CheckResult =
    if (n == 0) passed(s"0 $what") else failed(s"$n $what", n, Some(rows))
}
