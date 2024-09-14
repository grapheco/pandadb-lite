package org.grapheco.pandadb.facade

import org.grapheco.lynx.types.structural.{LynxNode, LynxPropertyKey}
import org.grapheco.pandadb.facade.SystemFacade.logger
import org.grapheco.pandadb.util.Logging
import org.grapheco.pandadb.{GraphDataBaseBuilder, PandaInstanceContext}

import scala.collection.concurrent.TrieMap
import collection.mutable.ListBuffer
import java.io.{Closeable, File}

/**
 * @Author renhao
 * @Description:
 * @Data 2024/5/30 16:02
 * @Modified By:
 */
object SystemFacade extends Closeable with Logging{//TODO support add / del db.

  private val dbMap: TrieMap[String, GraphDatabaseService] = new TrieMap[String, GraphDatabaseService]()
  private val userDbMap: TrieMap[Long, ListBuffer[String]] = new TrieMap[Long, ListBuffer[String]]() //todo keep the first db active

  private val dataPath = PandaInstanceContext.getDataPath

  private val sysDbDataPath = s"$dataPath/system"

  private var isInit = false
  val file = new File(sysDbDataPath)
  if (!file.exists()) {
    isInit = true
    file.mkdirs()
    logger.info(s"New created system data path (${sysDbDataPath})")
  }
  else {
    if (file.isFile) {
      throw new Exception(s"The system data path (${sysDbDataPath}) is invalid: not directory")
    }
  }

  private val sysDb: GraphDatabaseService = GraphDataBaseBuilder.newEmbeddedDatabase(sysDbDataPath, "system")

  if (isInit) {
    sysDb.executeQuery("Create (panda:USER {id: 1})-[:OWN]->(default:DB{name:'default'})")
    logger.info(s"system database initialized!")
  }

  sysDb.executeQuery("Match (d: DB) Return d", r=>
    r.records().foreach(record => {
      val dbName = record.get("d").get.asInstanceOf[LynxNode].property(LynxPropertyKey("name")).get.value.asInstanceOf[String]
      dbMap.put(dbName, GraphDataBaseBuilder.newEmbeddedDatabase(s"$dataPath/$dbName", dbName)) //TODO postpone db init
    }))

  sysDb.executeQuery("Match (u:USER)-[:OWN]->(d:DB) Return u, d", ret => {ret.records().foreach{r => {
    val userId = r.get("u").get.asInstanceOf[LynxNode].property(LynxPropertyKey("id")).get.value.asInstanceOf[Long]
    val dbName = r.get("d").get.asInstanceOf[LynxNode].property(LynxPropertyKey("name")).get.value.asInstanceOf[String]
    userDbMap.getOrElse(userId,{userDbMap.put(userId, new ListBuffer[String])})
    userDbMap.get(userId).get.append(dbName)
  }}})

  def getUserActiveDb(userId: Int) = {
    val dbName = userDbMap.get(userId).getOrElse(throw new Exception(s"User $userId has no db.")).head
    dbMap.get(dbName).get
  }

  override def close(): Unit = {
    dbMap.foreach(p => {p._2.close()})
    sysDb.close()
  }

}
