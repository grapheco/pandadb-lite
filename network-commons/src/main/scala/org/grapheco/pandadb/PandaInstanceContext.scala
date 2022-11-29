package org.grapheco.pandadb

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 15:58 2022/4/12
 * @Modified By:
 */
object PandaInstanceContext extends ContextMap {

  def setWorkerId(id: Short): Unit = {
    super.put("workerId", id)
  }

  def getWorkerId[Short]: Short = {
    super.get[Short]("workerId")
  }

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

  def getESPort(): Unit ={
    super.get[Int]("esPort")
  }
}
