# Contrôles qualité par couche (silver / gold)

## Principe

- Un **check** = un nom, une description, une gravité, un test sur un DataFrame (trait `Check`).
- Une **suite** = une liste de checks rattachée à **une couche** (SILVER / GOLD) et **une étape** (INPUT / OUTPUT / STANDALONE).
- Un **Validator** par runner : il connaît sa couche, refuse une suite d'une autre couche,
  exécute les checks, trace tout, et **arrête le runner** si un check `ERROR` échoue.

```
raw ──① INPUT──▶ Runner SILVER ──② OUTPUT──▶ merchant_holder_silver ──③ INPUT──▶ Runner GOLD ──④ OUTPUT──▶ merchant_holder_gold
```

## Arborescence

```
src/main/scala/com/awb/
├── dq/core/                    ← SOCLE commun (ne contient aucun métier)
│   ├── Model.scala             # Layer, Stage, Severity, Status
│   ├── Check.scala             # trait Check + RowCheck, DatasetCheck, SqlCheck
│   ├── CheckResult.scala
│   ├── Checks.scala            # prêts à l'emploi + fabriques (rows, dataset, sql, custom)
│   ├── CheckSuite.scala        # liste de checks + couche + étape
│   ├── CheckRecord.scala       # ligne d'historique, contexte, exception
│   ├── CheckRunner.scala       # exécution isolée de chaque check
│   ├── Validator.scala         # API des runners : input / output / standalone
│   ├── Reporter.scala          # résumé dans les logs
│   └── TrackingWriter.scala    # historique Iceberg (dq_check_history)
└── merchantholder/
    ├── silver/
    │   ├── checks/             # PorteurInputChecks, MonetiqueInputChecks,
    │   │                       # CoherenceSourcesChecks (SQL sur tables raw), MerchantHolderSilverContract
    │   └── MerchantHolderSilverRunner.scala
    └── gold/
        ├── checks/             # GoldInputChecks (réutilise le contrat silver), MerchantHolderGoldContract
        └── MerchantHolderGoldRunner.scala

src/test/scala/com/awb/
├── dq/core/CheckTypesSpec.scala          # chaque type de check, seul
├── dq/core/ValidatorSpec.scala           # arrêt, gravité, couche, étape, erreurs isolées
└── merchantholder/
    ├── TestData.scala                    # données simulées
    ├── SilverGoldSimulationSpec.scala    # 3 scénarios de bout en bout
    └── Simulation.scala                  # main à lancer pour VOIR les résumés et l'historique
```

## Écrire un check (4 façons)

```scala
// 1. Une ligne
Checks.rows("COUNT_EGAL_SS", col("count") =!= col("ss"))

// 2. Une classe ligne à ligne
object CarteFormat extends RowCheck {
  val name = "CARTE_FORMAT"; val description = "..."; val severity: Severity = Severity.Warning
  def condition = !col("num_carte").rlike("^[0-9]{16}$")
}

// 3. Un test sur tout le DataFrame
Checks.dataset("DATE_DU_JOUR") { df => val n = df.count(); (n > 0, s"$n lignes") }

// 4. Une requête SQL (tables raw, jointures...) : renvoie les lignes en anomalie
Checks.sql("CARTE_ABSENTE", "SELECT m.num_carte FROM raw.monetique m LEFT ANTI JOIN raw.porteur p ON ...")

// 5. Libre : implémenter Check et écrire run(df): CheckResult
```

## Lancer

```bash
sbt test                                   # tous les tests
sbt "testOnly *SilverGoldSimulationSpec"   # scénarios silver / gold
```

Pour voir les résumés : lancer `Simulation` depuis IntelliJ
(cocher *Add dependencies with "provided" scope to classpath*).
