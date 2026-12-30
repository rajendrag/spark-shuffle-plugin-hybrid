ThisBuild / scalaVersion := "2.13.18"
ThisBuild / version := "0.1.0-SNAPSHOT"
ThisBuild / publish / skip := true
ThisBuild / scalacOptions ++= Seq("-release:17", "-deprecation", "-feature")
ThisBuild / javacOptions ++= Seq("--release", "17")

val sparkVersion = sys.props.getOrElse("spark.version", "5.0.0-SNAPSHOT")
val localClasspath = sys.env.get("SPARK_CLASSPATH_FILE").map { path =>
  val entries = IO.read(file(path)).trim.split(java.io.File.pathSeparator).map(file)
  require(entries.nonEmpty && entries.forall(f => f.isAbsolute && f.exists),
    "Expected an absolute Spark classpath with existing entries")
  entries.toSeq
}

lazy val settingsForSpark = Seq(
  resolvers += Resolver.mavenLocal,
  libraryDependencies ++= Seq(
    "org.scalatest" %% "scalatest-funsuite" % "3.2.19" % Test
  ) ++ (if (localClasspath.isDefined) Nil else Seq(
    "org.apache.spark" %% "spark-core" % sparkVersion % Provided
  )),
  Compile / unmanagedJars ++= localClasspath.toSeq.flatten.map(Attributed.blank),
  Test / fork := true,
  Test / parallelExecution := false
)

lazy val plugin = project.in(file("."))
  .settings(settingsForSpark)
  .settings(name := "cloud-shuffle-plugin")

lazy val integration = project.in(file("integration"))
  .dependsOn(plugin)
  .settings(settingsForSpark)

integration / Test / javaOptions ++= Seq(
  "java.lang", "java.lang.invoke", "java.nio", "java.util", "sun.nio.ch"
).map(pkg => s"--add-opens=java.base/$pkg=ALL-UNNAMED")
