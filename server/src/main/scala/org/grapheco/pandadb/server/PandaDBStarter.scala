package org.grapheco.pandadb.server

import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.facade.SystemFacade
import org.grapheco.pandadb.util.Logging

import java.io.{File, FileReader}
import java.util.Properties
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
    val configFile: File = new File(args(0))
    PandaInstanceContext.setPandaHome(args(1))
    _initContext(configFile)
    logger.info("starting...")
    val server: PandaDBServer = new PandaDBServer(PandaInstanceContext.getPort)
    val webServer: PandaDBWebServer = new PandaDBWebServer(PandaInstanceContext.getWebPort, PandaInstanceContext.getPandaHome+"/web")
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

  // Caution: Init all the config item in this function.
  private def _initContext(configFile: File) = {
    val props: Properties = new Properties()
    props.load(new FileReader(configFile))
    PandaInstanceContext.setDataPath(Option(props.getProperty("datapath")))
    PandaInstanceContext.setPort(Option(props.getProperty("port")).map(_.toInt))
    PandaInstanceContext.setWebPort(Option(props.getProperty("webPort")).map(_.toInt))
    PandaInstanceContext.setClientIPWhiteList(Option(props.getProperty("clientIPWhiteList")))
    PandaInstanceContext.setPrivateKeyFilePath(Option(props.getProperty("privateKeyFilePath")))
    PandaInstanceContext.setCertChainFilePath(Option(props.getProperty("certChainFilePath")))
    PandaInstanceContext.setTrustCertCollectionFilePath(Option(props.getProperty("trustCertCollectionFilePath")))
  }
}
