
ThisBuild / scalaVersion := "2.13.18"

ThisBuild / evictionErrorLevel := Level.Warn

name := "smart-water-quality-monitoring"

version := "0.1.0"

libraryDependencies ++= Seq(
  // Kafka Producer
  "org.apache.kafka" % "kafka-clients" % "3.9.1",

  // JSON
  "com.fasterxml.jackson.core" % "jackson-databind" % "2.15.2",

  // MongoDB Scala Driver
  "org.mongodb.scala" %% "mongo-scala-driver" % "5.6.1",

  // Spark SQL and Streaming
  "org.apache.spark" %% "spark-sql" % "3.5.7",
  "org.apache.spark" %% "spark-sql-kafka-0-10" % "3.5.7",

  // MongoDB Spark Connector
  "org.mongodb.spark" %% "mongo-spark-connector" % "10.7.0",

  // Align MongoDB Driver Versions
  "org.mongodb" % "mongodb-driver-sync" % "5.6.1"
)

// Scala source directories
Compile / unmanagedSourceDirectories ++= Seq(
  baseDirectory.value / "producer",
  baseDirectory.value / "database",
  baseDirectory.value / "analytics",
  baseDirectory.value / "streaming"
)

// Handle dependency version conflicts
libraryDependencySchemes +=
  "com.github.luben" % "zstd-jni" % VersionScheme.Always

// Run applications in a separate JVM
Compile / run / fork := true

// Required JVM options for Spark when running through sbt
Compile / run / javaOptions ++= Seq(
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED"
)
