package com.awb.dq.core

import java.time.LocalDate

import org.apache.spark.sql.functions.col
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** Chaque type de check, testé seul sur un petit DataFrame construit à la main. */
class CheckTypesSpec extends AnyFunSuite with Matchers with SparkTestSession {

  import spark.implicits._

  private lazy val df = Seq(
    ("A", 10, 10, "2026-12-11"),
    ("B", 5,  7,  "2026-12-11"),
    ("C", 3,  3,  null)
  ).toDF("id", "count", "ss", "date_maj")

  test("RowCheck : Failed avec le nombre de lignes quand la condition est vérifiée") {
    val r = Checks.rows("COUNT_EGAL_SS", col("count") =!= col("ss")).run(df)
    r.status shouldBe Status.Failed
    r.failedCount shouldBe 1
    r.failedRows.get.collect().map(_.getString(0)) shouldBe Array("B")
  }

  test("RowCheck : Passed quand aucune ligne ne vérifie la condition") {
    Checks.rows("COUNT_POSITIF", col("count") < 0).run(df).status shouldBe Status.Passed
  }

  test("RowCheck écrit par un développeur (classe dédiée)") {
    object PasDeCountNul extends RowCheck {
      val name = "PAS_DE_COUNT_NUL"
      val description = "count > 0"
      val severity: Severity = Severity.Error
      def condition = col("count") === 0
    }
    PasDeCountNul.run(df).status shouldBe Status.Passed
  }

  test("notNull détecte les valeurs nulles") {
    val r = Checks.notNull("date_maj").run(df)
    r.status shouldBe Status.Failed
    r.failedCount shouldBe 1
  }

  test("columnsExist : échoue proprement et liste les colonnes manquantes") {
    val r = Checks.columnsExist(Seq("id", "count", "colonne_absente")).run(df)
    r.status shouldBe Status.Failed
    r.message should include("colonne_absente")
  }

  test("DatasetCheck libre : test sur tout le DataFrame") {
    val check = Checks.dataset("AU_MOINS_3_LIGNES") { d =>
      val n = d.count()
      (n >= 3, s"$n lignes")
    }
    check.run(df).status shouldBe Status.Passed
  }

  test("freshness : données présentes à la date attendue") {
    Checks.freshness("date_maj", LocalDate.of(2026, 12, 11)).run(df).status shouldBe Status.Passed
    Checks.freshness("date_maj", LocalDate.of(2026, 12, 12)).run(df).status shouldBe Status.Failed
  }

  test("uniqueValues : une carte liée à deux comptes est détectée") {
    val cartes = Seq(
      ("4111", "C1", "H1"),
      ("4111", "C2", "H1"),   // même carte, autre compte
      ("4222", "C3", "H2")
    ).toDF("num_carte", "num_cpt", "numero_personne_host")

    val r = Checks.uniqueValues("CARTE_UNIQUE", Seq("num_carte"), Seq("num_cpt", "numero_personne_host")).run(cartes)
    r.status shouldBe Status.Failed
    r.failedCount shouldBe 1
    r.failedRows.get.select("num_carte").as[String].collect() shouldBe Array("4111")
  }

  test("SqlCheck : requête sur une jointure de deux tables") {
    Seq("4111", "4222").toDF("num_carte").createOrReplaceTempView("t_porteur")
    Seq("4111", "4999").toDF("num_carte").createOrReplaceTempView("t_monetique")

    val check = Checks.sql("CARTE_ABSENTE",
      "SELECT m.num_carte FROM t_monetique m LEFT ANTI JOIN t_porteur p ON m.num_carte = p.num_carte")

    val r = check.run(spark.emptyDataFrame)
    r.status shouldBe Status.Failed
    r.failedCount shouldBe 1
  }
}
