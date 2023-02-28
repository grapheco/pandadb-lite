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
    if (args.length != 1) sys.error("Need conf file path.")
    val configFile: File = new File(args(0))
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
    if(props.containsKey("esHostName")&&props.containsKey("esPort")){
      logger.info("Enable  external index engine of elasticsearch")
      PandaInstanceContext.setESHostName(props.getProperty("esHostName"))
      PandaInstanceContext.setESPort(props.getProperty("esPort").toInt)
    }else{
      logger.info("The external index engine is not started")
    }
    if (props.containsKey("minioEndPoint") && props.containsKey("minioAccessKey")
      && props.containsKey("minioSecretKey")) {
      PandaInstanceContext.setMinioEndPoint(props.getProperty("minioEndPoint"))
      PandaInstanceContext.setMinioAccessKey(props.getProperty("minioAccessKey"))
      PandaInstanceContext.setMinioSecretKey(props.getProperty("minioSecretKey"))
      PandaInstanceContext.setMinioBucketName(props.getProperty("minioBucketName"))
      PandaInstanceContext.setMinioBucketName {
        if (props.containsKey("minioBucketName")) props.getProperty("minioBucketName")
        else "default"
      }
    }
  }
}
