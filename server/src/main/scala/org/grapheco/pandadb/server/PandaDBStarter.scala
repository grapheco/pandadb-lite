package org.grapheco.pandadb.server

import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.server.web.PandaDBWebServer
import org.grapheco.pandadb.util.Logging

import org.grapheco.pandadb.raft.PandaRpcServer
import scala.concurrent.{Await, Future}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration.Duration

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 09:24 2022/4/19
 * @Modified By:
 */

object PandaDBStarter extends Logging {

  def main(args: Array[String]): Unit = {
    /*
      started by script of pandadb.sh
      args(0): pandadb.conf file path
     */

    if (args.length < 1) sys.error("Need conf file path.")
    PandaInstanceContext.initialize(args(0), args(1) )

    logger.info("starting...")
    val server: PandaDBServer = new PandaDBServer(PandaInstanceContext.getPort)
    val webPath = new java.io.File(getClass.getProtectionDomain.getCodeSource.getLocation.getPath).getParentFile.getParent+"/web"
    logger.info(s"web dir is: $webPath")
    val webServer: PandaDBWebServer = new PandaDBWebServer(PandaInstanceContext.getWebPort, webPath)
    if(PandaInstanceContext.getHaNodes().split(";").length > 1){
      val raftSever = new PandaRpcServer(PandaInstanceContext.getHaPort)
      raftSever.start()
    }
    val serverFuture = Future {
      try {
        server.start()
      } catch {
        case e: Exception =>
          logger.error("Failed to start PandaDBServer", e)
          sys.exit(1)
      }
    }
    val webServerFuture = Future {
      try {
        webServer.start()
      } catch {
        case e: Exception =>
          logger.error("Failed to start PandaDBWebServer", e)
          sys.exit(1)
      }
    }
    try {
      Await.result(serverFuture, Duration.Inf)
      Await.result(webServerFuture, Duration.Inf)
    } catch {
      case e: Exception =>
        logger.error("An exception occurred during the startup process", e)
        sys.exit(1)
    }
  }

}
