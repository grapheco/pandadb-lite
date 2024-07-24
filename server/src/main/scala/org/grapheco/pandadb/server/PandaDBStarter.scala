package org.grapheco.pandadb.server

import org.grapheco.pandadb.{GraphDataBaseBuilder, PandaInstanceContext}
import org.grapheco.pandadb.facade.GraphDatabaseService
import org.grapheco.pandadb.util.Logging

import java.io.{File, FileReader}
import java.util.Properties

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
    val db: GraphDatabaseService = GraphDataBaseBuilder.newEmbeddedDatabase(PandaInstanceContext.getDataPath)
    val server: PandaDBServer = new PandaDBServer(PandaInstanceContext.getPort, db)
    val webServer: PandaDBWebServer = new PandaDBWebServer(PandaInstanceContext.getWebPort, db)
    webServer.start()
    server.start()
  }

  // Caution: Init all the config item in this function.
  private def _initContext(configFile: File) = {
    val props: Properties = new Properties()
    props.load(new FileReader(configFile))

    PandaInstanceContext.setDataPath(Option(props.getProperty("datapath")))
    PandaInstanceContext.setPort(Option(props.getProperty("port")).map(_.toInt))
    PandaInstanceContext.setWebPort(Option(props.getProperty("webPort")).map(_.toInt))
  }
}
