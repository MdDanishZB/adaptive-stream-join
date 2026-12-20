ThisBuild / scalaVersion := "2.13.16" // the version Spark 4.0.5 is built with
ThisBuild / version      := "0.1.0"
ThisBuild / scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked", "-Xlint:_,-byname-implicit", "-release", "17")

// Pinned: BatchContext relies on an internal property of this Spark version (covered by a test).
val sparkVersion = "4.0.5"

val testDeps = Seq(
  "org.scalatest"     %% "scalatest"       % "3.2.19"   % Test,
  "org.scalatestplus" %% "scalacheck-1-18" % "3.2.19.0" % Test
)

// Spark on Java 17+ needs these internals opened.
val sparkJavaOptions = Seq(
  "java.lang", "java.lang.invoke", "java.lang.reflect", "java.io", "java.net", "java.nio",
  "java.util", "java.util.concurrent", "java.util.concurrent.atomic"
).map(p => s"--add-opens=java.base/$p=ALL-UNNAMED") ++ Seq(
  "--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
  "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
  "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
  "-Djdk.reflect.useDirectMethodHandle=false"
)

lazy val stageCluster    = taskKey[File]("Collects the jars that run-cluster-demo.sh submits to YARN")
lazy val writeLaunchArgs = taskKey[File]("Writes the java argument file used by run-demo.sh")

// Join logic, routing, controller and workload source. No Spark, so tests take seconds.
lazy val core = project
  .settings(name := "awj-core", libraryDependencies ++= testDeps)

// The baseline and adaptive joins as Spark Structured Streaming queries.
lazy val sparkJobs = (project in file("spark-jobs"))
  .dependsOn(core)
  .settings(
    name := "awj-spark-jobs",
    libraryDependencies ++= ("org.apache.spark" %% "spark-sql" % sparkVersion) +: testDeps,
    Test / fork := true,
    Test / parallelExecution := false,
    Test / javaOptions ++= sparkJavaOptions ++ Seq("-Xmx3g")
  )

// The live demo: HTTP server and dashboard.
lazy val demo = project
  .dependsOn(sparkJobs)
  .settings(
    name := "awj-demo",
    writeLaunchArgs := {
      val cp   = (Runtime / fullClasspath).value.files.mkString(java.io.File.pathSeparator)
      val out  = target.value / "launch.args"
      val args = sparkJavaOptions ++ Seq("-Xmx4g", "-cp", "\"" + cp + "\"", "awj.demo.Main")
      IO.writeLines(out, args)
      out
    },
    // Spark itself is already installed on the cluster, so only our three jars are needed.
    stageCluster := {
      val dir = target.value / "cluster"
      Seq((core / Compile / packageBin).value, (sparkJobs / Compile / packageBin).value, (Compile / packageBin).value)
        .zip(Seq("awj-core.jar", "awj-spark-jobs.jar", "awj-demo.jar"))
        .foreach { case (jar, name) => IO.copyFile(jar, dir / name) }
      dir
    }
  )

lazy val root = (project in file("."))
  .aggregate(core, sparkJobs, demo)
  .settings(name := "awj", publish / skip := true)
