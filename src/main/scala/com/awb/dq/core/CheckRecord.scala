package com.awb.dq.core

import java.sql.{Date, Timestamp}
import java.time.LocalDate

/** Où et quand s'exécute une suite. */
final case class CheckContext(
  layer: Layer,
  runner: String,
  stage: Stage,
  dataset: String,
  suite: String,
  runId: String,
  runDate: LocalDate,
  runTs: Timestamp
)

/** Une ligne de la table de suivi = un check exécuté. */
final case class CheckRecord(
  run_id: String,
  run_date: Date,
  run_ts: Timestamp,
  layer: String,
  runner: String,
  stage: String,
  dataset: String,
  suite: String,
  check_name: String,
  description: String,
  severity: String,
  status: String,
  failed_count: Long,
  message: String,
  duration_ms: Long,
  sample: String
) {
  /** Un check Error qui n'est pas Passed bloque le runner. */
  def isBlocking: Boolean = severity == Severity.Error.name && status != Status.Passed.name
}

final class DataQualityException(message: String, val records: Seq[CheckRecord]) extends RuntimeException(message)
