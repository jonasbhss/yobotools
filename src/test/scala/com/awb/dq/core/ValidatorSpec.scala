package com.awb.dq.core

import org.apache.spark.sql.functions.col
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** Comportement du Validator : arrêt, gravité, couche, étape, isolement des erreurs. */
class ValidatorSpec extends AnyFunSuite with Matchers with SparkTestSession {

  import spark.implicits._

  private lazy val df = Seq(("A", 1), ("B", -1)).toDF("id", "valeur")

  private def suite(l: Layer, s: Stage, cs: Check*): CheckSuite = new CheckSuite {
    override val name   = "SUITE_TEST"
    val layer: Layer    = l
    val stage: Stage    = s
    val checks: Seq[Check] = cs
  }

  test("un check ERROR en échec arrête le runner") {
    val v = new Validator(spark, Layer.Silver, "RunnerTest")
    val s = suite(Layer.Silver, Stage.Input, Checks.rows("VALEUR_POSITIVE", col("valeur") < 0))

    val e = intercept[DataQualityException](v.input("DS", df, s))
    e.getMessage should include("VALEUR_POSITIVE")
    e.getMessage should include("[SILVER]")
    v.release()
  }

  test("un check WARNING en échec n'arrête pas le runner, mais il est tracé") {
    val v = new Validator(spark, Layer.Silver, "RunnerTest")
    val s = suite(Layer.Silver, Stage.Input,
      Checks.rows("VALEUR_POSITIVE", col("valeur") < 0, Severity.Warning))

    val out = v.input("DS", df, s)
    out.count() shouldBe 2

    val rec = v.history.head
    rec.status shouldBe "FAILED"
    rec.severity shouldBe "WARNING"
    rec.failed_count shouldBe 1
    rec.sample should include("\"id\":\"B\"")
    v.release()
  }

  test("un check qui plante est ERRORED et n'empêche pas les autres de s'exécuter") {
    val v = new Validator(spark, Layer.Silver, "RunnerTest")
    val s = suite(Layer.Silver, Stage.Input,
      Checks.rows("COLONNE_ABSENTE", col("n_existe_pas") > 0, Severity.Warning),
      Checks.notEmpty(Severity.Warning))

    v.input("DS", df, s)
    v.history.map(r => r.check_name -> r.status) shouldBe Seq(
      "COLONNE_ABSENTE" -> "ERRORED",
      "NOT_EMPTY"       -> "PASSED")
    v.release()
  }

  test("une suite SILVER est refusée dans un runner GOLD") {
    val v = new Validator(spark, Layer.Gold, "RunnerGold")
    val s = suite(Layer.Silver, Stage.Input, Checks.notEmpty())
    val e = intercept[IllegalArgumentException](v.input("DS", df, s))
    e.getMessage should include("SILVER")
  }

  test("une suite INPUT est refusée en OUTPUT") {
    val v = new Validator(spark, Layer.Silver, "RunnerTest")
    val s = suite(Layer.Silver, Stage.Input, Checks.notEmpty())
    intercept[IllegalArgumentException](v.output("DS", df, s))
  }

  test("chaque ligne d'historique porte la couche, le runner, l'étape et le dataset") {
    val v = new Validator(spark, Layer.Gold, "RunnerGold")
    v.output("MA_TABLE_GOLD", df, suite(Layer.Gold, Stage.Output, Checks.notEmpty()))

    val r = v.history.head
    (r.layer, r.runner, r.stage, r.dataset, r.suite) shouldBe
      ("GOLD", "RunnerGold", "OUTPUT", "MA_TABLE_GOLD", "SUITE_TEST")
    v.release()
  }

  test("un SqlCheck peut lire le dataset validé par son nom (vue temporaire)") {
    val v = new Validator(spark, Layer.Silver, "RunnerTest")
    val s = suite(Layer.Silver, Stage.Input,
      Checks.sql("VALEUR_NEGATIVE_SQL", "SELECT * FROM MON_DS WHERE valeur < 0", Severity.Warning))

    v.input("MON_DS", df, s)
    v.history.head.failed_count shouldBe 1
    v.release()
  }
}
