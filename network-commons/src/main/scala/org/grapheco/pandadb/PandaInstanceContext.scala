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
    super.get[String]("pandaHome")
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
    super.get[String]("dataPath")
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
//
//  def getObject(dbNmae: String, objectName: String): Object = {
//    super.get[Object](s"$dbNmae/$objectName")
//  }
//  def setObject(dbNmae: String, objectName: String, instance: Object): Unit ={
//    super.put[Object](s"$dbNmae/$objectName", instance)
//  }

  def setPrivateKeyFilePath(path: Option[String]): Unit = {
    super.put("privateKeyFilePath", path)
  }

  def getPrivateKeyFilePath: Option[String] = {
    super.getOption[String]("privateKeyFilePath")
  }

  def setCertChainFilePath(path: Option[String]): Unit = {
    super.put("certChainFilePath", path)
  }

  def getCertChainFilePath: Option[String] = {
    super.getOption[String]("certChainFilePath")
  }

  def setTrustCertCollectionFilePath(path: Option[String]): Unit = {
    super.put("trustCertCollectionFilePath", path)
  }

  def getTrustCertCollectionFilePath: Option[String] = {
    super.getOption[String]("trustCertCollectionFilePath")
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
    PandaInstanceContext.setDataPath(Option(props.getProperty("datapath")))
    PandaInstanceContext.setBackupDataPath(Option(props.getProperty("backupDataPath")))
    PandaInstanceContext.setPort(Option(props.getProperty("port")).map(_.toInt))
    PandaInstanceContext.setWebPort(Option(props.getProperty("webPort")).map(_.toInt))
    PandaInstanceContext.setClientIPWhiteList(Option(props.getProperty("clientIPWhiteList")))
    PandaInstanceContext.setPrivateKeyFilePath(Option(props.getProperty("privateKeyFilePath")))
    PandaInstanceContext.setCertChainFilePath(Option(props.getProperty("certChainFilePath")))
    PandaInstanceContext.setTrustCertCollectionFilePath(Option(props.getProperty("trustCertCollectionFilePath")))
  }

}
