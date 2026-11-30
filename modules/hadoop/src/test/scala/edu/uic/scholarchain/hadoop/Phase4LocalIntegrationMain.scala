package edu.uic.scholarchain.hadoop

import java.nio.file.{Files, Paths}

/** Explicit real Hadoop integration entrypoint. Invoke with the prepared immutable Phase 4 config;
  * it is intentionally separate from the portable unit-test suite because Windows lacks native
  * Hadoop runtime setup.
  */
object Phase4LocalIntegrationMain {
  def main(args: Array[String]): Unit = {
    require(args.length == 1, "usage: Phase4LocalIntegrationMain <phase4.conf>")
    HadoopConfigLoader.load(Paths.get(args(0))) match {
      case Left(e)  => sys.error(e)
      case Right(c) =>
        Phase4Driver.runAll(c) match {
          case Right((true, true)) =>
            val root = Paths.get(c.outputRoot, "run=" + c.runId, "snapshot=" + c.snapshot)
            require(Files.exists(root.resolve("graph-export")), "missing graph export output")
            require(Files.exists(root.resolve("summary.json")), "missing job summary")
            println("PHASE4_LOCAL_INTEGRATION_SUCCESS run=" + c.runId + " root=" + root)
          case other => sys.error("PHASE4_LOCAL_INTEGRATION_FAILED " + other)
        }
    }
  }
}
