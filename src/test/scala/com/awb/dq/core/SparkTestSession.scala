package com.awb.dq.core

import org.apache.spark.sql.SparkSession

/** Spark local partagé par tous les tests. */
trait SparkTestSession {
  lazy val spark: SparkSession = SparkTestSession.spark
}

object SparkTestSession {
  lazy val spark: SparkSession = {
    val s = SparkSession.builder()
      .master("local[2]")
      .appName("dq-tests")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
    s.sparkContext.setLogLevel("WARN")
    s
  }
}
