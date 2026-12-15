package com.awb.dq.core

/** Résumé lisible d'une suite, pour les logs. */
object Reporter {

  def summary(ctx: CheckContext, records: Seq[CheckRecord]): String = {
    val header =
      s"=== DQ [${ctx.layer.name}] ${ctx.runner} | ${ctx.stage.name} | dataset=${ctx.dataset} | suite=${ctx.suite} ==="
    val lines = records.map { r =>
      val tag = r.status match {
        case "PASSED" => "[OK]"
        case "FAILED" => "[KO]"
        case _        => "[!!]"
      }
      f"$tag%-5s ${r.check_name}%-40s ${r.severity}%-8s ${r.message} (${r.duration_ms} ms)"
    }
    (header +: lines).mkString("\n")
  }
}
