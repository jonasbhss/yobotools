package com.awb.dq.core

import scala.util.{Failure, Success, Try}

import org.apache.spark.sql.DataFrame

/** Exécute les checks d'une suite, un par un, en isolant les erreurs. */
object CheckRunner {

  def execute(df: DataFrame, suite: CheckSuite, ctx: CheckContext, sampleSize: Int): Seq[CheckRecord] =
    suite.checks.map { check =>
      val start = System.currentTimeMillis()

      // Un check qui plante ne doit pas empêcher les autres de s'exécuter
      val result = Try(check.run(df)) match {
        case Success(r) => r
        case Failure(e) =>
          CheckResult(Status.Errored, s"${e.getClass.getSimpleName}: ${Option(e.getMessage).getOrElse("").take(500)}")
      }

      val duration = System.currentTimeMillis() - start

      val sample = result.failedRows
        .filter(_ => sampleSize > 0 && result.status == Status.Failed)
        .map(rows => Try(rows.limit(sampleSize).toJSON.collect().mkString("[", ",", "]")).getOrElse("[]"))
        .getOrElse("")

      CheckRecord(
        run_id       = ctx.runId,
        run_date     = java.sql.Date.valueOf(ctx.runDate),
        run_ts       = ctx.runTs,
        layer        = ctx.layer.name,
        runner       = ctx.runner,
        stage        = ctx.stage.name,
        dataset      = ctx.dataset,
        suite        = ctx.suite,
        check_name   = check.name,
        description  = check.description,
        severity     = check.severity.name,
        status       = result.status.name,
        failed_count = result.failedCount,
        message      = result.message,
        duration_ms  = duration,
        sample       = sample
      )
    }
}
