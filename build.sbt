
ThisBuild / scalaVersion := "2.13.18"

name := "smart-water-quality-monitoring"

version := "0.1.0"

libraryDependencies ++= Seq(
  "org.apache.kafka" % "kafka-clients" % "3.9.1",
  "com.fasterxml.jackson.core" % "jackson-databind" % "2.17.3"
)

Compile / unmanagedSourceDirectories += baseDirectory.value / "producer"
libraryDependencies += "org.mongodb.scala" %% "mongo-scala-driver" % "5.6.1"

Compile / unmanagedSourceDirectories += baseDirectory.value / "database"
libraryDependencies += "org.apache.spark" %% "spark-sql" % "3.5.7"

Compile / unmanagedSourceDirectories += baseDirectory.value / "analytics"
libraryDependencySchemes += "com.github.luben" % "zstd-jni" % VersionScheme.Always