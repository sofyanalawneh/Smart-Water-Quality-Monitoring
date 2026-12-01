
ThisBuild / scalaVersion := "2.13.18"

ThisBuild / evictionErrorLevel := Level.Warn

name := "smart-water-quality-monitoring"

version := "0.1.0"

libraryDependencies ++= Seq(
  "org.apache.kafka" % "kafka-clients" % "3.9.1",
  "com.fasterxml.jackson.core" % "jackson-databind" % "2.15.2",
  "org.apache.spark" %% "spark-sql" % "3.5.7",
  "org.apache.spark" %% "spark-sql-kafka-0-10" % "3.5.7"
)

Compile / unmanagedSourceDirectories += baseDirectory.value / "producer"

Compile / unmanagedSourceDirectories += baseDirectory.value / "streaming"

ThisBuild / evictionErrorLevel := Level.Warn
Compile / run / fork := true

Compile / run / javaOptions ++= Seq(
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED"
)
