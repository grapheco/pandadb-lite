package org.grapheco.pandadb.server

import org.grapheco.pandadb.PandaInstanceContext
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
//    if (args.length != 1) sys.error("Need conf file path.")
//    val configFile: File = new File(args(0))
    val configFile: File = new File("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/server/src/test/testInput/pandadb.properties")
    _initContext(configFile)
    logger.info("starting...")
    val server: PandaDBServer = new PandaDBServer(PandaInstanceContext.getPort, PandaInstanceContext.getDataPath)
    server.start()
  }

  // Caution: Init all the config item in this function.
  private def _initContext(configFile: File) = {
    val props: Properties = new Properties()
    props.load(new FileReader(configFile))

    PandaInstanceContext.setAIPMClientIP(props.getProperty("aipm.ip"))
    PandaInstanceContext.setDataPath(props.getProperty("datapath"))
    PandaInstanceContext.setPort(props.getProperty("port").toInt)
  }
}
