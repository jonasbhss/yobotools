package com.awb.dq.core

import org.apache.spark.sql.SparkSession

/** Historique de tous les checks exécutés (toutes couches, tous runners) dans une table Iceberg. */
object TrackingWriter {

  def ensureTable(spark: SparkSession, table: String): Unit =
    spark.sql(
      s"""CREATE TABLE IF NOT EXISTS $table (
         |  run_id       STRING,
         |  run_date     DATE,
         |  run_ts       TIMESTAMP,
         |  layer        STRING,
         |  runner       STRING,
         |  stage        STRING,
         |  dataset      STRING,
         |  suite        STRING,
         |  check_name   STRING,
         |  description  STRING,
         |  severity     STRING,
         |  status       STRING,
         |  failed_count BIGINT,
         |  message      STRING,
         |  duration_ms  BIGINT,
         |  sample       STRING
         |) USING iceberg
         |PARTITIONED BY (run_date, layer)""".stripMargin)

  /** Ajout (append) : on garde l'historique de chaque exécution. */
  def write(spark: SparkSession, records: Seq[CheckRecord], table: String): Unit =
    if (records.nonEmpty) {
      import spark.implicits._
      ensureTable(spark, table)
      records.toDF().writeTo(table).append()
    }
}
