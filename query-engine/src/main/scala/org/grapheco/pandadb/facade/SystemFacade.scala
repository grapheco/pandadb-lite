package org.grapheco.pandadb.facade

import org.grapheco.lynx.types.structural.{LynxNode, LynxPropertyKey, LynxRelationship}
import org.grapheco.pandadb.util.Logging
import org.grapheco.pandadb.{GraphDataBaseBuilder, PandaInstanceContext}

import scala.collection.concurrent.TrieMap
import collection.mutable.ListBuffer
import java.io.{Closeable, File}
import java.security.SecureRandom
import org.apache.commons.codec.binary.Base64.encodeBase64String

import java.time.Instant
import org.grapheco.pandadb.serializer.BaseSerializer
import org.grapheco.pandadb.serializer.BaseSerializer.{encodeAny, encodeArray, encodeString}
import org.grapheco.pandadb.store.storage.{KeyValueDBTransaction, RocksDBStorageFactory, RocksDBStorageTX}
import org.rocksdb.BackupInfo

import java.net.InetAddress
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.JavaConverters._

object SystemFacade extends Closeable with Logging {

  private val status: AtomicInteger = new AtomicInteger(0) // o is running, 1 is closing
  private val OpenedDbMap: TrieMap[String, GraphDatabaseService] = new TrieMap[String, GraphDatabaseService]()

  private val messageDigest = java.security.MessageDigest.getInstance("MD5")

  private val dataPath = PandaInstanceContext.getDataPath

  private val sysDbDataPath = s"$dataPath/system"
  private var isInit: Boolean = false
  private var sysDb: GraphFacade = null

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

  sysDb = GraphDataBaseBuilder.newEmbeddedDatabase(sysDbDataPath, "system").asInstanceOf[GraphFacade]

  private var rawDB: RocksDBStorageTX = RocksDBStorageFactory.getTXDB(s"$sysDbDataPath/rawData")

  getOrStartDBService("default")

  if (isInit) {
    assert(addUser("system", "admin"))// super admin user
    assert(addUser("panda", "panda"))// default user
    assert(addDB("panda", "default"))
    logger.info(s"system database initialized!")
  }

  def getOrStartDBService(dbName: String): GraphDatabaseService = {
    if (dbName == "system") return sysDb
    val graphDataService = OpenedDbMap.getOrElse(dbName, {
      val dbService = GraphDataBaseBuilder.newEmbeddedDatabase(s"$dataPath/$dbName", dbName)
      OpenedDbMap.put(dbName, dbService)
      dbService
    })
    graphDataService
  }

  def addUser(name: String, passwd: String): Boolean = {
    val tx = sysDb.beginTransaction()
    val resetStatus = tx.executeQuery(s"Match (u:USER {name: '$name'}) Return u").records().toList.length
    if(resetStatus!=0) {
      tx.close()
      return false
    }
    val salt = new SecureRandom().nextInt(1000)
    val passwdMD = messageDigest.digest((passwd+salt).getBytes(java.nio.charset.StandardCharsets.UTF_8))
    tx.executeQuery(s"Create (u:USER {name: '$name', password: '${encodeBase64String(passwdMD)}', salt: '$salt'})")
    tx.commit()
    tx.close()
    true
  }

  def addDB(userName: String, dbName: String): Boolean = {
    val tx = sysDb.beginTransaction()
    val resetStatus = tx.executeQuery(s"Match (d:DB{name: '$dbName'}) Return d").records().length
    if(resetStatus!=0) {
      tx.close()
      return false
    }
    val resetStatus4 = tx.executeQuery(s"Create (d:DB {name: '$dbName'}) Return d").records().length
    if(resetStatus4!=1) {
      tx.rollback()
      tx.close()
      return false
    }
    val resetStatus2 = tx.executeQuery(s"Match (u:USER {name: '$userName'}), (d:DB{name: '$dbName'}) Create (u)-[r:privilege]->(d) set r.type = ${Privilege.OWN.id} Return d").records().toList.length
    if(resetStatus2!=1) {
      tx.rollback()
      tx.close()
      return false
    }
    val resetStatus3 = tx.executeQuery(s"Match (u:USER {name: 'system'}), (d:DB{name: '$dbName'}) Create (u)-[r:privilege]->(d) set r.type = ${Privilege.GOVERN.id} Return d").records().toList.length
    if(resetStatus3!=1) {
      tx.rollback()
      tx.close()
      return false
    }
    tx.commit()
    tx.close()
    true
  }

  def authenticateUser(name: String, passwd: String, channelId: String): Boolean = {
    listUsers().get(name).exists(userInfo => {
      userInfo._1 == encodeBase64String(messageDigest.digest((passwd + userInfo._2).getBytes(java.nio.charset.StandardCharsets.UTF_8)))
    })
  }

  def listUserDBs(userName: String, dbName: Option[String] = None): List[(String, Privilege.Value)] = {
    val dbStr = dbName.map(n => s"{name: '$n'}").getOrElse("")
    sysDb.executeQuery(s"Match (u:USER)-[r]->(d:DB) Return u, d, r")
    val ret = sysDb.executeQuery(s"Match (u:USER{name:'$userName'})-[r:privilege]->(d:DB$dbStr) Return u, d, r", ret => {
      ret.records().toList.map(r => {
        val dbName = r.get("d").get.asInstanceOf[LynxNode].property(LynxPropertyKey("name")).get.value.asInstanceOf[String]
        val rel = r.get("r").get.value.asInstanceOf[LynxRelationship].property(LynxPropertyKey("type")).get.value.asInstanceOf[Long]
        (dbName, Privilege(rel.toInt))
      })
    })
    ret
  }

  def useDB(userName: String, dbName: String, channelId: String): Option[(String, Privilege.Value)] = {// return allowed action
    val allowedActionsMaybe = listUserDBs(userName, Some(dbName)).headOption
    if (allowedActionsMaybe.isEmpty) return None
    val tx = sysDb.beginTransaction()
    val r = tx.executeQuery(s"Match (u:USER {name: '$userName'})-[r:USING{id:'$channelId'}]->(d:DB) Delete r").records().toList
    if(r.length > 1) {
      tx.close()
      throw UseDBException(s"DB run in exception, as $userName had used multiple dbs concurrently")
    }
    tx.executeQuery(s"Match (u:USER {name: '$userName'}), (d:DB {name: '$dbName'}) Create (u)-[r:USING{id: '$channelId'}]->(d)")
    tx.commit()
    tx.close()
    allowedActionsMaybe.map(p => (dbName, p._2))
  }

  def getUsingDb(userName: String, defaultDB: Option[String], channelId: String): Option[(String, Privilege.Value)] = {
    val dbStr = defaultDB.map(n => s"{name:'$n'}").getOrElse("")
    val dbMaybe = sysDb.executeQuery(s"Match (u:USER {name: '$userName'})-[r:USING{id: '$channelId'}]->(d:DB$dbStr) Return d", ret => {
      ret.records().toList.map(r => r.get("d").get.asInstanceOf[LynxNode].property(LynxPropertyKey("name")).get.value.asInstanceOf[String])
    }).headOption
    listUserDBs(userName, dbMaybe).headOption
  }

  def initStatistic():  Iterable[(Long, Long, Long, Map[String, Long], Map[String, Long])] = synchronized {//todo fix: can only count opened dbs
    val list = new ListBuffer[(Long, Long, Long, Map[String, Long], Map[String, Long])]
    OpenedDbMap.filter(kv=>kv._1!="system").map(kv=>kv._2.asInstanceOf[GraphFacade].statisticsStoreAPI.newTransaction())
      .foreach(tx=>list.append((tx.nodeCount, tx.relationCount, tx.blobCount, tx.getNodeLabelNameCountMap, tx.getRelationTypeNameCountMap)))
    val activeDbName = OpenedDbMap.filter(kv=>kv._1!="system").keys.toSeq
    listDBs().filter(kv=>kv!="system").foreach(kv => {
      if(!activeDbName.contains(kv)){
        try{
          val tempDb = GraphDataBaseBuilder.newEmbeddedDatabase(s"$dataPath/${kv}", kv).asInstanceOf[GraphFacade]
          val tx = tempDb.statisticsStoreAPI.newTransaction()
          list.append((tx.nodeCount, tx.relationCount, tx.blobCount, tx.getNodeLabelNameCountMap, tx.getRelationTypeNameCountMap))
          tempDb.close()
        }catch {
          case e: Exception => println(e.getMessage)
        }

      }
    })
    list
  }

  def saveKeyValue(catalog: String, key: String, value: Any) ={
    if(catalog.startsWith("__ts__")) throw new Error("catalog of kv cannot be start with the reserved keyword '__ts__'")
    val txDB: KeyValueDBTransaction = rawDB.beginTransaction()
    txDB.put(encodeString(key), encodeAny(value), encodeString(catalog))
    txDB.commit()
    txDB.close()
  }

  def saveTimeSerialData(catalog: String, key: String, timeSerialValue: Array[(Instant, Any)]) = {
    if(catalog.startsWith("__ts__")) throw new Error("catalog of kv cannot be start with the reserved keyword '__ts__'")
    val txDB: KeyValueDBTransaction = rawDB.beginTransaction()
    timeSerialValue.foreach(v => {
      txDB.put(encodeArray(Array(key, v._1.toEpochMilli)), encodeAny(v._2), encodeString(s"__ts__$catalog"))
    })
    txDB.commit()
    txDB.close()
  }

  def getKeyValue(catalog: String, key: String): Option[Any] ={
    if(catalog.startsWith("__ts__")) throw new Error("catalog of kv cannot be start with the reserved keyword '__ts__'")
    val binData = rawDB.rocksDB.get(rawDB.getCFHandler(encodeString(catalog)), encodeString(key))
    if (binData == null) return None
    Some(BaseSerializer.decodeAny(binData))
  }

  def getKeyValues(catalog: String): Array[(String, Any)] ={
    if(catalog.startsWith("__ts__")) throw new Error("catalog of kv cannot be start with the reserved keyword '__ts__'")
    val itr = rawDB.rocksDB.newIterator(rawDB.getCFHandler(encodeString(catalog)))
    itr.seekToFirst()
    val arr = collection.mutable.ArrayBuffer[(String, Any)]()
    while(itr.isValid) {
      BaseSerializer.decodeAny(itr.key()) match {
        case key: String =>
          val value = BaseSerializer.decodeAny(itr.value())
          arr.append((key, value))
        case _ =>
          itr.close()
          return arr.toArray
      }
      itr.next()
    }
    itr.close()
    arr.toArray
  }

  //Time Range: [beginDatetime, endDatetime)
  def getTimeSerialData(catalog: String, key: String, beginDatetime: Instant = Instant.MIN, endDatetime: Instant = Instant.MAX): Array[(Instant, Any)] ={
    if(catalog.startsWith("__ts__")) throw new Error("catalog of kv cannot be start with the reserved keyword '__ts__'")
    val binDataItr = rawDB.rocksDB.newIterator(rawDB.getCFHandler(encodeString(s"__ts__$catalog")))
    val beginKey = encodeArray(Array(key, beginDatetime.toEpochMilli))
    binDataItr.seek(beginKey)
    val timeSerialValue = collection.mutable.ArrayBuffer[(Instant, Any)]()
    while(binDataItr.isValid) {
      val keyTimeArray = BaseSerializer.decodeArray(binDataItr.key())
      if (keyTimeArray(0).asInstanceOf[String] != key) {
        binDataItr.close()
        return timeSerialValue.toArray
      }
      val curInstantTime = Instant.ofEpochMilli(keyTimeArray(1).asInstanceOf[Long])
      if(! curInstantTime.isBefore(endDatetime)) {
        binDataItr.close()
        return timeSerialValue.toArray
      }
      val data = BaseSerializer.decodeAny(binDataItr.value())
      timeSerialValue.append((curInstantTime, data))
      binDataItr.next()
    }
    binDataItr.close()
    timeSerialValue.toArray
  }

  //Time Range: [beginDatetime, endDatetime)
  def getTimeSerialKeyValues(catalog: String, beginDatetime: Instant = Instant.MIN, endDatetime: Instant = Instant.MAX): Array[(String, Array[(Instant, Any)])] ={
    if(catalog.startsWith("__ts__")) throw new Error("catalog of kv cannot be start with the reserved keyword '__ts__'")
    val cfHandler = rawDB.getCFHandler(encodeString(s"__ts__$catalog"))
    val binDataItr = rawDB.rocksDB.newIterator(cfHandler)
    binDataItr.seekToFirst()
    val totalArr = collection.mutable.ArrayBuffer[(String, Array[(Instant, Any)])]()
    var arr = collection.mutable.ArrayBuffer[(Instant, Any)]()
    var curKey: String = null
    while(binDataItr.isValid) {
      BaseSerializer.decodeAny(binDataItr.key()) match {
        case key: Array[_] =>
          if(! key(0).isInstanceOf[String] || ! key(1).isInstanceOf[Long]) throw new Exception("key should always be of Array(string, long) type")
          val testKey = key(0).asInstanceOf[String]
          val curInstantTime = Instant.ofEpochMilli(key(1).asInstanceOf[Long])
          if (curInstantTime.isBefore(beginDatetime)) {
            val beginKey = encodeArray(Array(testKey, beginDatetime.toEpochMilli))
            binDataItr.seek(beginKey)
          } else if (!curInstantTime.isBefore(endDatetime)) {
            val endKey = encodeArray(Array(testKey, Instant.MAX.toEpochMilli))
            binDataItr.seekForPrev(endKey)
            binDataItr.next()
          } else {
            val value = BaseSerializer.decodeAny(binDataItr.value())
            if (curKey != testKey) {
              if(curKey != null) {
                totalArr.append((curKey, arr.toArray))
                arr = collection.mutable.ArrayBuffer[(Instant, Any)]()
              }
              curKey = key(0).asInstanceOf[String]
            }
            arr.append((curInstantTime, value))
            binDataItr.next()
          }
        case _ =>
          if (arr.nonEmpty) totalArr.append((curKey, arr.toArray))
          binDataItr.close()
          return totalArr.toArray
      }
    }
    if (arr.nonEmpty) totalArr.append((curKey, arr.toArray))
    binDataItr.close()
    totalArr.toArray
  }

  def deleteKeyValue(catalog: String, key: String) ={
    if(catalog.startsWith("__ts__")) throw new Error("catalog of kv cannot be start with the reserved keyword '__ts__'")
    val txDB: KeyValueDBTransaction = rawDB.beginTransaction()
    txDB.delete(encodeString(key), encodeString(catalog))
    txDB.commit()
    txDB.close()
  }

  def deleteKeyValues(catalog: String) ={
    if(catalog.startsWith("__ts__")) throw new Error("catalog of kv cannot be start with the reserved keyword '__ts__'")
    val txDB: KeyValueDBTransaction = rawDB.beginTransaction()
    txDB.deleteByShard(encodeString(catalog))
    txDB.commit()
    txDB.close()
  }

  def deleteTimeSerialData(catalog: String, key: String, beginDatetime: Instant = Instant.MIN, endDatetime: Instant = Instant.MAX) ={
    if(catalog.startsWith("__ts__")) throw new Error("catalog of kv cannot be start with the reserved keyword '__ts__'")
    val txDB: KeyValueDBTransaction = rawDB.beginTransaction()
    txDB.deleteRange(encodeArray(Array(key, beginDatetime.toEpochMilli)), encodeArray(Array(key, endDatetime.toEpochMilli)), encodeString(s"__ts__$catalog"))
    txDB.commit()
    txDB.close()
  }

  def deleteTimeSerialKeyValues(catalog: String) ={
    if(catalog.startsWith("__ts__")) throw new Error("catalog of kv cannot be start with the reserved keyword '__ts__'")
    val txDB: KeyValueDBTransaction = rawDB.beginTransaction()
    txDB.deleteByShard((encodeString(s"__ts__$catalog")))
    txDB.commit()
    txDB.close()
  }

  def logOperation(user: String, ip: InetAddress, operationType: String, action: String) = {
    val time = java.time.Instant.now()
    val key = UUID.randomUUID().toString
    val content = new org.json.JSONObject(Map("key" -> key,
      "operationTime" -> time.toEpochMilli,
      "userName" -> user,
      "operationType" -> operationType,
      "operationContent" -> action,
      "ipAddress" -> ip).asJava).toString
    SystemFacade.saveTimeSerialData(s"operationLog_$operationType", key, Array((time, content)))
  }

  def backup(dbName: String, backupPath: String = PandaInstanceContext.getBackupDataPath, keepBackupsCount: Int = 10): Unit = {
    RocksDBStorageFactory.backupAllOpenedRocksDBs(dbName: String, backupPath, keepBackupsCount)
  }

  def listBackups(dbName: String, backupPath: String = PandaInstanceContext.getBackupDataPath): Map[String, Iterable[(BackupInfo, String, String)]] = {
    RocksDBStorageFactory.listBackupsOfAllOpenedRocksDBs(dbName: String, backupPath)
  }

  def restore(dbName: String, fromBackupPath: String = PandaInstanceContext.getBackupDataPath, version: String): Unit = {
    RocksDBStorageFactory.restoreAllEverOpenedRocksDBs(dbName: String, fromBackupPath, version)
    close()
    reloadSysDb()
  }

  private def reloadSysDb(): Unit = {
    status.set(0)
    rawDB = RocksDBStorageFactory.getTXDB(s"$sysDbDataPath/rawData")
    sysDb = GraphDataBaseBuilder.newEmbeddedDatabase(sysDbDataPath, "system").asInstanceOf[GraphFacade]
  }

  def grantPrivilege(fromUserName: String, toUserName: String, dbName: String, privilegeType: Privilege.Value): Boolean = {// todo optional cascade auth
    if (! checkPrivilege(fromUserName, dbName, privilegeType)) return false
    val existedPri = sysDb.executeQuery(s"Match (u:USER {name: '$toUserName'})-[p:privilege]->(d:DB{name:'$dbName'}) Return p.type as t", ret => {
      ret.records().toList.map(_.get("t").get.value.asInstanceOf[Long])
    })
    val resetStatus = if (existedPri.isEmpty) {
      sysDb.executeQuery(s"Match (u:USER {name: '$toUserName'}), (d:DB{name:'$dbName'}) Create (u)-[p:privilege{type: ${privilegeType.id}}]->(d) Return p", ret => ret.records().toList.length)
    } else {
      val priType = if (existedPri.head.toInt < privilegeType.id) existedPri.head.toInt else privilegeType.id
      sysDb.executeQuery(s"Match (u:USER {name: '$toUserName'})-[p:privilege]->(d:DB{name:'$dbName'}) Set p.type=$priType", ret => ret.records().toList.length)
    }
    resetStatus == 1
  }

  def revokePrivilege(fromUserName: String, toUserName: String, dbName: String,  privilegeType: Privilege.Value): Boolean = {// todo owner cannot revoke himself
    if (! checkPrivilege(fromUserName, dbName, Privilege.OWN)) return false
    sysDb.executeQuery(s"Match (u:USER {name: '$toUserName'})-[p:privilege{type: ${privilegeType.id}}]->(d:DB{name:'$dbName'}) Delete p")
    true
  }

  def checkPrivilege(userName: String, dbName: String, privilege: Privilege.Value): Boolean = {
    listUserDBs(userName, Some(dbName)).exists(_._2.id<=privilege.id)
  }

  private def listUsers(): Map[String, (String, String)] = {
    sysDb.executeQuery(s"Match (u:USER) Return u", ret => ret.records().toList.map(_.get("u").get.asInstanceOf[LynxNode]).map(un => {//TODO .toList why??
      val name = un.property(LynxPropertyKey("name")).get.value.asInstanceOf[String]
      val pwd = un.property(LynxPropertyKey("password")).get.value.asInstanceOf[String]
      val salt = un.property(LynxPropertyKey("salt")).get.value.asInstanceOf[String]
      name -> (pwd, salt)
    })).toMap
  }

  private def listDBs(): List[String] = {
    sysDb.executeQuery(s"Match (d:DB) Return d", ret => { ret.records().toList.map(_.get("d").get.asInstanceOf[LynxNode]) }).map(un => {
      un.property(LynxPropertyKey("name")).get.value.asInstanceOf[String]
    })
  }

  //  private def listDBUsers() = {
  //    val dbUserMap: TrieMap[String, ListBuffer[String]] = new TrieMap[String, ListBuffer[String]]()
  //    sysDb.executeQuery("Match (u:USER)-[:OWN]->(d:DB) Return u, d", ret => {ret.records().foreach{r => {
  //      val userName = r.get("u").get.asInstanceOf[LynxNode].property(LynxPropertyKey("name")).get.value.asInstanceOf[String]
  //      val dbName = r.get("d").get.asInstanceOf[LynxNode].property(LynxPropertyKey("name")).get.value.asInstanceOf[String]
  //      dbUserMap.getOrElse(dbName,{dbUserMap.put(dbName, new ListBuffer[String])})
  //      dbUserMap(dbName).append(userName)
  //    }}})
  //    dbUserMap
  //  }

  private def stopDBService(dbName: String) = {
    OpenedDbMap(dbName).close()
    OpenedDbMap.remove(dbName)
  }

  private def stopAllDBService() = {
    OpenedDbMap.foreach{ case (dbName: String, dbService: GraphDatabaseService) => dbService.close() }
    OpenedDbMap.clear()
  }


  override def close(): Unit = {
    if (status.get() == 1) return
    status.set(1)
    rawDB.close()
    stopAllDBService()
    sysDb.close()
  }

}

case class UseDBException(str: String) extends Exception

object Privilege extends Enumeration {val GOVERN, OWN, RW, R = Value}
