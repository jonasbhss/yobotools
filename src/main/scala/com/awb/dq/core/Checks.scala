package com.awb.dq.core

import java.time.LocalDate

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._

/** Checks prêts à l'emploi + fabriques pour écrire un check en une ligne. */
object Checks {

  // ------------------------------------------------------------------ fabriques

  /** Lignes en anomalie = lignes qui vérifient `condition`. */
  def rows(name: String, condition: Column, severity: Severity = Severity.Error, description: String = ""): Check = {
    val (nm, cond, sev) = (name, condition, severity)
    val desc = if (description.isEmpty) s"aucune ligne ne doit vérifier : $condition" else description
    new RowCheck {
      val name: String         = nm
      val severity: Severity   = sev
      val description: String  = desc
      def condition: Column    = cond
    }
  }

  /** Test libre sur le DataFrame entier. */
  def dataset(name: String, severity: Severity = Severity.Error, description: String = "")
             (f: DataFrame => (Boolean, String)): Check = {
    val (nm, sev, desc) = (name, severity, description)
    new DatasetCheck {
      val name: String        = nm
      val severity: Severity  = sev
      val description: String = desc
      def evaluate(df: DataFrame): (Boolean, String) = f(df)
    }
  }

  /** Requête SQL qui renvoie les lignes en anomalie. */
  def sql(name: String, query: String, severity: Severity = Severity.Error, description: String = ""): Check = {
    val (nm, q, sev, desc) = (name, query, severity, description)
    new SqlCheck {
      val name: String        = nm
      val query: String       = q
      val severity: Severity  = sev
      val description: String = desc
    }
  }

  /** Check entièrement libre. */
  def custom(name: String, severity: Severity = Severity.Error, description: String = "")
            (f: DataFrame => CheckResult): Check = {
    val (nm, sev, desc) = (name, severity, description)
    new Check {
      val name: String        = nm
      val severity: Severity  = sev
      val description: String = desc
      def run(df: DataFrame): CheckResult = f(df)
    }
  }

  // ------------------------------------------------------------------ prêts à l'emploi

  /** Toutes les colonnes attendues existent (insensible à la casse). */
  def columnsExist(columns: Seq[String], severity: Severity = Severity.Error, name: String = "COLUMNS_EXIST"): Check =
    dataset(name, severity, s"colonnes présentes : ${columns.mkString(", ")}") { df =>
      val present = df.columns.map(_.toLowerCase).toSet
      val missing = columns.filterNot(c => present(c.toLowerCase))
      (missing.isEmpty,
        if (missing.isEmpty) "toutes les colonnes sont présentes" else s"colonnes manquantes : ${missing.mkString(", ")}")
    }

  /** Au moins une ligne (sans compter toute la table). */
  def notEmpty(severity: Severity = Severity.Error, name: String = "NOT_EMPTY"): Check =
    dataset(name, severity, "le DataFrame contient au moins une ligne") { df =>
      val ok = df.head(1).nonEmpty
      (ok, if (ok) "données présentes" else "DataFrame vide")
    }

  /** Volume minimal. */
  def minRows(min: Long, severity: Severity = Severity.Error, name: String = "MIN_ROWS"): Check =
    dataset(name, severity, s"au moins $min ligne(s)") { df =>
      val n = df.count()
      (n >= min, s"$n ligne(s), minimum attendu $min")
    }

  /** Colonne ni nulle ni vide. */
  def notNull(column: String, severity: Severity = Severity.Error, name: String = ""): Check =
    rows(
      if (name.isEmpty) s"NOT_NULL_${column.toUpperCase}" else name,
      col(column).isNull || trim(col(column).cast("string")) === "",
      severity,
      s"$column doit être renseignée"
    )

  /** Valeur conforme à une regex (les null sont ignorés : les contrôler avec notNull). */
  def matches(column: String, regex: String, severity: Severity = Severity.Error, name: String = ""): Check =
    rows(
      if (name.isEmpty) s"FORMAT_${column.toUpperCase}" else name,
      col(column).isNotNull && !col(column).cast("string").rlike(regex),
      severity,
      s"$column doit respecter $regex"
    )

  /** Pas de doublon sur la clé. */
  def noDuplicate(keys: Seq[String], severity: Severity = Severity.Error, name: String = ""): Check =
    custom(
      if (name.isEmpty) s"NO_DUPLICATE_${keys.map(_.toUpperCase).mkString("_")}" else name,
      severity,
      s"une seule ligne par ${keys.mkString(", ")}"
    ) { df =>
      val dup = df.groupBy(keys.map(col): _*).count().filter(col("count") > 1)
      CheckResult.fromCount(dup.count(), "clé(s) en double", dup)
    }

  /** Pour chaque clé, une seule valeur par colonne de `values` (ex. carte -> un compte, un host). */
  def uniqueValues(name: String, keys: Seq[String], values: Seq[String],
                   severity: Severity = Severity.Error): Check =
    custom(name, severity, s"chaque ${keys.mkString(", ")} a une seule valeur de ${values.mkString(", ")}") { df =>
      val aggs = values.flatMap(v => Seq(countDistinct(col(v)).as(s"nb_$v"), collect_set(col(v)).as(s"valeurs_$v")))
      val ko = df.groupBy(keys.map(col): _*)
        .agg(aggs.head, aggs.tail: _*)
        .filter(values.map(v => col(s"nb_$v") > 1).reduce(_ || _))
      CheckResult.fromCount(ko.count(), "clé(s) avec plusieurs valeurs", ko)
    }

  /** Des données existent à la date attendue. */
  def freshness(dateColumn: String, expected: LocalDate, severity: Severity = Severity.Error, name: String = ""): Check =
    dataset(
      if (name.isEmpty) s"FRESHNESS_${dateColumn.toUpperCase}" else name,
      severity,
      s"présence de données au $expected sur $dateColumn"
    ) { df =>
      val n = df.filter(to_date(col(dateColumn)) === lit(java.sql.Date.valueOf(expected))).count()
      (n > 0, s"$n ligne(s) au $expected")
    }
}
