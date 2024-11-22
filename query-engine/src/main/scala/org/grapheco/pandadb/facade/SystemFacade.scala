package org.grapheco.pandadb.facade

import org.grapheco.lynx.types.structural.{LynxId, LynxNode, LynxPropertyKey}
import org.grapheco.lynx.types.property.LynxString
import org.grapheco.pandadb.util.Logging
import org.grapheco.pandadb.{GraphDataBaseBuilder, PandaInstanceContext}

import scala.collection.concurrent.TrieMap
import collection.mutable.ListBuffer
import java.io.{Closeable, File}
import java.security.SecureRandom
import org.apache.commons.codec.binary.Base64.encodeBase64String

import scala.concurrent._
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration.Duration
import java.time.Instant
import org.grapheco.pandadb.serializer.BaseSerializer
import org.grapheco.pandadb.serializer.BaseSerializer.{encodeAny, encodeArray, encodeString, encodeStringMap}
import org.grapheco.pandadb.store.storage.{KeyValueDBTransaction, RocksDBStorageFactory, RocksDBStorageTX}
import org.rocksdb.{BackupEngine, BackupEngineOptions, BackupInfo, ColumnFamilyDescriptor, ColumnFamilyHandle, Env}

import java.util.concurrent.atomic.AtomicInteger
import scala.collection.mutable

object SystemFacade extends Closeable with Logging{//TODO support add / del db.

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
    addDB("system")
    addUser("system", "admin")
    addPrivilege("system", "system", "OWN")
    addDB("default")
    addUser("panda", "panda")
    addPrivilege("panda", "default", "OWN")
    logger.info(s"system database initialized!")
  }

  def reloadSysDb(): Unit = {
    status.set(0)
    rawDB = RocksDBStorageFactory.getTXDB(s"$sysDbDataPath/rawData")
    sysDb = GraphDataBaseBuilder.newEmbeddedDatabase(sysDbDataPath, "system").asInstanceOf[GraphFacade]
  }

  def authenticateUser(name: String, passwd: String): Boolean = {
    sysDb.executeQuery(s"Match (u:USER {name: '$name'}) Return u", ret => {
      val userList = ret.records().map(_.get("u").get).toList
      userList collect { case u: LynxNode =>
        val pwd = u.property(LynxPropertyKey("password")).get
        val salt = u.property(LynxPropertyKey("salt")).get
        (pwd, salt)
      }
    }).collect { case (passwdEncrypted: LynxString, salt: LynxString) =>
      passwdEncrypted.v == encodeBase64String(messageDigest.digest((passwd + salt.v).getBytes(java.nio.charset.StandardCharsets.UTF_8
      )))
    }.headOption.getOrElse(false)
  }

  def addUser(name: String, passwd: String): Unit = { //TODO check duplicated user
    val salt = new SecureRandom().nextInt(1000)
    val passwdMD = messageDigest.digest((passwd+salt).getBytes(java.nio.charset.StandardCharsets.UTF_8))
    sysDb.executeQuery(s"Create (panda:USER {name: '$name', password: '${encodeBase64String(passwdMD)}', salt: '$salt'})")
  }

  def addDB(name: String): Unit = {
    sysDb.executeQuery(s"Create (d:DB{name: '$name'})")
  }

  def listUserDBs() = {
    val userDbMap: TrieMap[String, ListBuffer[String]] = new TrieMap[String, ListBuffer[String]]() //todo keep the first db active
    sysDb.executeQuery("Match (u:USER)-[:OWN]->(d:DB) Return u, d", ret => {
      ret.records()
        .foreach{r => {
      val userName = r.get("u").get.asInstanceOf[LynxNode].property(LynxPropertyKey("name")).get.value.asInstanceOf[String]
      val dbName = r.get("d").get.asInstanceOf[LynxNode].property(LynxPropertyKey("name")).get.value.asInstanceOf[String]
      userDbMap.getOrElse(userName,{userDbMap.put(userName, new ListBuffer[String])})
      userDbMap(userName).append(dbName)
    }}})
    userDbMap
  }

  def listDBUsers() = {
    val dbUserMap: TrieMap[String, ListBuffer[String]] = new TrieMap[String, ListBuffer[String]]()
    sysDb.executeQuery("Match (u:USER)-[:OWN]->(d:DB) Return u, d", ret => {ret.records().foreach{r => {
      val userName = r.get("u").get.asInstanceOf[LynxNode].property(LynxPropertyKey("name")).get.value.asInstanceOf[String]
      val dbName = r.get("d").get.asInstanceOf[LynxNode].property(LynxPropertyKey("name")).get.value.asInstanceOf[String]
      dbUserMap.getOrElse(dbName,{dbUserMap.put(dbName, new ListBuffer[String])})
      dbUserMap(dbName).append(userName)
    }}})
    dbUserMap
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

  def stopDBService(dbName: String) = {
    OpenedDbMap(dbName).close()
    OpenedDbMap.remove(dbName)
  }

  def stopAllDBService() = {
    OpenedDbMap.foreach{ case (dbName: String, dbService: GraphDatabaseService) => dbService.close() }
    OpenedDbMap.clear()
  }

  def addPrivilege(userName: String, dbName: String, privilegeType: String): Unit = {
    sysDb.executeQuery(s"Match (u:USER {name: '$userName'}), (d:DB{name:'$dbName'}) Create (u)-[:${privilegeType.toUpperCase}]->(d)")
  }

  def getUserActiveDb(userName: String) = {
    val dbName = listUserDBs().get(userName).getOrElse(throw new Exception(s"User $userName has no db.")).head
    getOrStartDBService(dbName)
  }

  def getExistsUserMapDb(): Map[String, GraphDatabaseService] = {
    listUserDBs().map(kv=>(kv._1, getOrStartDBService(kv._2.head))).toMap
  }

  def initStatistic():  Iterable[(Long, Long, Long, Map[String, Long], Map[String, Long])] = synchronized {//todo fix: can only count opened dbs
    val list = new ListBuffer[(Long, Long, Long, Map[String, Long], Map[String, Long])]
    OpenedDbMap.filter(kv=>kv._1!="system").map(kv=>kv._2.asInstanceOf[GraphFacade].statisticsStoreAPI.newTransaction())
      .foreach(tx=>list.append((tx.nodeCount, tx.relationCount, tx.blobCount, tx.getNodeLabelNameCountMap, tx.getRelationTypeNameCountMap)))
    val activeDbName = OpenedDbMap.filter(kv=>kv._1!="system").keys.toSeq
    val currentDbNames = listUserDBs.toMap.values.map(_.head).toSet
    currentDbNames.filter(kv=>kv!="system").foreach(kv => {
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

  override def close(): Unit = {
    if (status.get() == 1) return
    status.set(1)
    rawDB.close()
    stopAllDBService()
    sysDb.close()
  }
}
