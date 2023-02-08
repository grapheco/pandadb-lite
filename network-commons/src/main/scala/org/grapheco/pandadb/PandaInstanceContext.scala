package org.grapheco.pandadb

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

  def setDataPath(path: String): Unit = {
    //todo: check whether the path is illegal.
    // for a new instance, the path should be empty
    // for an old instance, the path should include a description file.
    super.put("dataPath", path)
  }

  def getDataPath: String = {
    super.get[String]("dataPath")
  }

  def setPort(port: Int): Unit = {
    super.put("bindPort", port)
  }

  def getPort: Int = {
    super.get[Int]("bindPort")
  }

  def setESHostName(esHostName:String): Unit ={
    super.put("esHostName",esHostName)
  }

  def getESHostName(): String ={
    super.get[String]("esHostName")
  }

  def setESPort(port: Int): Unit ={
    super.put("esPort",port)
  }

  def getESPort(): Int = {
    super.get[Int]("esPort")
  }

  def setMinioEndPoint(minioEndPoint:String):Unit = {
    super.put("minioEndPoint",minioEndPoint)
  }

  def getMinioEndPoint():String = {
    super.get[String]("minioEndPoint")
  }

  def setMinioAccessKey(minioAccessKey:String):Unit = {
    super.put("minioAccessKey",minioAccessKey)
  }

  def getMinioAccessKey(): String = {
    super.get[String]("minioAccessKey")
  }

  def setMinioSecretKey(minioSecretKey: String): Unit = {
    super.put("minioSecretKey", minioSecretKey)
  }

  def getMinioSecretKey(): String = {
    super.get[String]("minioSecretKey")
  }

  def setMinioBucketName(minioBucketName: String): Unit = {
    super.put("minioBucketName", minioBucketName)
  }

  def getMinioBucketName(): String = {
    super.get[String]("minioBucketName")
  }

  def getBlobESHostName(): String = {
    super.get[String]("blobESHostName")
  }

  def setBlobESHostName(blobESHostName: String): Unit = {
    super.put("blobESHostName", blobESHostName)
  }
  def getBlobESPort(): Int = {
    super.get[Int]("blobESPort")
  }

  def setBlobESPort(blobESPort: Int): Unit = {
    super.put("blobESPort", blobESPort)
  }
}
