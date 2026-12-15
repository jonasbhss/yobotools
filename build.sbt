ThisBuild / scalaVersion := "2.12.15"   // aligner sur la version Scala de Spark 3 de votre CDP

lazy val sparkVersion = "3.3.2"          // aligner sur la version Spark de votre CDP

lazy val root = (project in file("."))
  .settings(
    name := "dq-merchantholder",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-sql" % sparkVersion % Provided,
      "org.scalatest"    %% "scalatest" % "3.2.17"     % Test
    ),
    // Spark en local pour les tests
    Test / fork := true,
    Test / parallelExecution := false,
    Test / javaOptions ++= Seq("-Xmx2g")
    // Java 17 uniquement : ajouter "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED" (refusé par Java 8)
  )
