package com.awb.merchantholder

import com.awb.dq.core.{DataQualityException, Layer, SparkTestSession, Validator}
import com.awb.merchantholder.TestData._
import com.awb.merchantholder.gold.MerchantHolderGoldRunner
import com.awb.merchantholder.silver.MerchantHolderSilverRunner
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** Scénarios de bout en bout : raw -> silver -> gold, avec les contrôles à chaque étape. */
class SilverGoldSimulationSpec extends AnyFunSuite with Matchers with SparkTestSession {

  private def runSilver(v: Validator) =
    MerchantHolderSilverRunner.run(v,
      spark.table("raw_porteur"), spark.table("raw_monetique"),
      "raw_porteur", "raw_monetique")

  test("Scénario 1 – données propres : silver puis gold passent") {
    registerRaw(spark, porteurPropre)

    val vSilver = new Validator(spark, Layer.Silver, MerchantHolderSilverRunner.Name, runDate = RunDate)
    val silver  = runSilver(vSilver)

    silver.count() shouldBe 3                                       // 4111, 4222, 4333
    vSilver.history.filter(_.severity == "ERROR").map(_.status).distinct shouldBe Seq("PASSED")
    // 4999 absente de porteur : signalé en WARNING, le runner continue
    vSilver.history.find(_.check_name == "CARTE_MONETIQUE_ABSENTE_PORTEUR").get.status shouldBe "FAILED"
    vSilver.history.map(_.stage).distinct.sorted shouldBe Seq("INPUT", "OUTPUT", "STANDALONE")

    val vGold = new Validator(spark, Layer.Gold, MerchantHolderGoldRunner.Name, runDate = RunDate)
    val gold  = MerchantHolderGoldRunner.run(vGold, silver)

    gold.count() shouldBe 2                                         // H1 (2 cartes), H2
    vGold.history.map(_.layer).distinct shouldBe Seq("GOLD")

    vSilver.release(); vGold.release()
  }

  test("Scénario 2 – carte liée à deux comptes : le runner SILVER s'arrête AVANT le calcul") {
    registerRaw(spark, porteurCarteEnDouble)

    val v = new Validator(spark, Layer.Silver, MerchantHolderSilverRunner.Name, runDate = RunDate)
    val e = intercept[DataQualityException](runSilver(v))

    e.getMessage should include("CARTE_DERNIERE_VERSION_UNIQUE")
    val rec = e.records.find(_.check_name == "CARTE_DERNIERE_VERSION_UNIQUE").get
    (rec.layer, rec.stage, rec.dataset, rec.failed_count) shouldBe ("SILVER", "INPUT", "PORTEUR", 1L)
    rec.sample should include("4444444444444444")

    // aucun check OUTPUT n'a tourné : le calcul n'a pas été lancé
    v.history.exists(_.stage == "OUTPUT") shouldBe false
    v.release()
  }

  test("Scénario 3 – silver corrompue : le runner GOLD la refuse en entrée") {
    val v = new Validator(spark, Layer.Gold, MerchantHolderGoldRunner.Name, runDate = RunDate)
    val e = intercept[DataQualityException](MerchantHolderGoldRunner.run(v, silverDf(spark, silverCorrompue)))

    val rec = e.records.find(_.check_name == "NO_DUPLICATE_NUM_CARTE").get
    (rec.layer, rec.runner, rec.stage) shouldBe ("GOLD", "MerchantHolderGoldRunner", "INPUT")
    v.release()
  }
}
