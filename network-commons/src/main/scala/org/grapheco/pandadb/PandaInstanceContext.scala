package org.grapheco.pandadb

import io.jsonwebtoken.{Jwts, SignatureAlgorithm}

import java.io.{File, FileReader}
import java.util.Properties
import javax.crypto.SecretKey
import scala.collection.immutable.HashSet

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 15:58 2022/4/12
 * @Modified By:
 */
object PandaInstanceContext extends ContextMap {

  val blobIdGenerator = new SnowIdGenerator

  def setWorkerId(id: Short): Unit = {
    super.put("workerId", id)
  }

  def getWorkerId[Short]: Short = {
    super.get[Short]("workerId")
  }

  def setAIPMClientIP(ip: String) = super.put("aipmIP", ip)

  def getAIPMClientIP[String]: String = super.get[String]("aipmIP")

  def setPandaHome(path: String): Unit = {
    super.put("pandaHome", path)
  }

  def getPandaHome: String = {
    try{
      super.get[String]("pandaHome")
    }catch {
      case e: ContextMapException => System.getProperty("user.dir")
      case e: Exception => throw e
    }
  }

  def setDataPath(path: Option[String]): Unit = {
    //todo: check whether the path is illegal.
    // for a new instance, the path should be empty
    // for an old instance, the path should include a description file.
    if(path.isEmpty){
      super.put("dataPath", getPandaHome+"/data/graph.db")
    }else{
      super.put("dataPath", path.get)
    }
  }

  def getDataPath: String = {
    try{
      super.get[String]("dataPath")
    }catch {
      case e: ContextMapException => System.getProperty("user.dir") + "/data/graph.db"
      case e: Exception => throw e
    }
  }

  def setBackupDataPath(path: Option[String]): Unit = {
    //todo: check whether the path is illegal.
    // for a new instance, the path should be empty
    if(path.isEmpty){
      super.put("backupDataPath", getPandaHome+"/data/graph.db.backups")
    }else{
      super.put("backupDataPath", path.get)
    }
  }

  def getBackupDataPath: String = {
    super.get[String]("backupDataPath")
  }

  def setHaNodes(ips: Option[String]): Unit = {
    if(ips.isEmpty){
      super.put("haNodes", "127.0.0.1")
    }else{
      super.put("haNodes", ips.get)
    }
  }

  def getHaNodes(): String = {
    try{
      super.get[String]("haNodes")
    }catch {
      case e: ContextMapException => "127.0.0.1"
      case e: Exception => throw e
    }
  }

  def setHaPort(port: Option[Int]): Unit = {
    if(port.isEmpty){
      super.put("haPort", 7601)
    }else{
      super.put("haPort", port.get)
    }
  }

  def getHaPort: Int = {
    super.get[Int]("haPort")
  }

  def setPort(port: Option[Int]): Unit = {
    if(port.isEmpty){
      super.put("bindPort", 7600)
    }else{
      super.put("bindPort", port.get)
    }

  }

  def getPort: Int = {
    super.get[Int]("bindPort")
  }

  def setWebPort(port: Option[Int]): Unit = {
    if(port.isEmpty){
      super.put("webPort", 7680)
    }else{
      super.put("webPort", port.get)
    }
  }

  def getWebPort: Int = {
    super.get[Int]("webPort")
  }

  def setPrivateKeyFilePath(path: String): Unit = {
    super.put("privateKeyFilePath", path)
  }

  def getPrivateKeyFilePath: String = {
    super.getOption[String]("privateKeyFilePath").get
  }

  def setCertChainFilePath(path: String): Unit = {
    super.put("certChainFilePath", path)
  }

  def getCertChainFilePath: String = {
    super.getOption[String]("certChainFilePath").get
  }

  def setTrustCertCollectionFilePath(path: String): Unit = {
    super.put("trustCertCollectionFilePath", path)
  }

  def getTrustCertCollectionFilePath: String = {
    super.getOption[String]("trustCertCollectionFilePath").get
  }

  def setClientIPWhiteList(ipList: Option[String]): Unit = {
    super.put("clientIPWhiteList", ipList.toList.flatMap(_.split(',').map(_.trim)))
  }

  def getClientIPWhiteList: List[String] = {
    super.get[List[String]]("clientIPWhiteList")
  }

  def initialize(configFilePath: String, homePath: String) = {
    PandaInstanceContext.setPandaHome(homePath)
    val props: Properties = new Properties()
    props.load(new FileReader(new File(configFilePath)))
    PandaInstanceContext.setHaPort(Option(props.getProperty("haPort")).map(_.toInt))
    PandaInstanceContext.setHaNodes(Option(props.getProperty("haNodes")))
    PandaInstanceContext.setDataPath(Option(props.getProperty("datapath")))
    PandaInstanceContext.setBackupDataPath(Option(props.getProperty("backupDataPath")))
    PandaInstanceContext.setPort(Option(props.getProperty("port")).map(_.toInt))
    PandaInstanceContext.setWebPort(Option(props.getProperty("webPort")).map(_.toInt))
    PandaInstanceContext.setClientIPWhiteList(Option(props.getProperty("clientIPWhiteList")))
    PandaInstanceContext.setPrivateKeyFilePath(props.getProperty("privateKeyFilePath"))
    PandaInstanceContext.setCertChainFilePath(props.getProperty("certChainFilePath"))
    PandaInstanceContext.setTrustCertCollectionFilePath(props.getProperty("trustCertCollectionFilePath"))
  }

}
