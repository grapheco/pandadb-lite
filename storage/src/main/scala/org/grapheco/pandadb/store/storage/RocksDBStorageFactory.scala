package org.grapheco.pandadb.store.storage

import org.apache.commons.io.FileUtils
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.exception.DBOpenException
import org.grapheco.pandadb.util.Logging
import org.rocksdb._

import java.io.File
import scala.collection.JavaConverters._
import scala.collection.concurrent.TrieMap
import scala.collection.mutable.ListBuffer

object RocksDBStorageFactory extends Logging{
  RocksDB.loadLibrary()
  private val restoringDir = s"${PandaInstanceContext.getDataPath}_restoring"

  val allEverOpenedRocksDBs: TrieMap[String, ListBuffer[(String, RocksDB)]] = new TrieMap[String, ListBuffer[(String, RocksDB)]]()

  def checkDir(path: String): Unit = {
    val dir = new File(path)
    if (!dir.exists()) {
      dir.mkdirs()
    }
    if (dir.exists && !dir.isDirectory)
      throw new IllegalStateException("Invalid db path, it's a regular file: " + path)
  }

  def getDB(path: String,
              createIfMissing: Boolean = true,
              withBloomFilter: Boolean = true,
              isHDD: Boolean = false,
              useForImporter: Boolean = false,
              prefix: Int = 0,
            rocksDBConfigBuilder: RocksDBConfigBuilder = new RocksDBConfigBuilder(None)): RocksDBStorage = {
    checkDir(path)
    rocksDBConfigBuilder.init()
    val options = rocksDBConfigBuilder.getOptions()

    val dbOptions: DBOptions = new DBOptions(options)
    val columnFamilyOptions = new ColumnFamilyOptions(options)

    val columnFamilyNames: java.util.List[Array[Byte]] = RocksDB.listColumnFamilies(options, path)
    val columnFamilyDescriptors:java.util.List[ColumnFamilyDescriptor] = new java.util.ArrayList[ColumnFamilyDescriptor]
    columnFamilyNames.forEach(n=>columnFamilyDescriptors.add(new ColumnFamilyDescriptor(n, columnFamilyOptions)))
    if(columnFamilyDescriptors.size()==0) {
      columnFamilyDescriptors.add(new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, columnFamilyOptions))
    }
    val columnFamilyHandles = new java.util.ArrayList[ColumnFamilyHandle]()
    try {
      val db = new RocksDBStorage(RocksDB.open(dbOptions, path, columnFamilyDescriptors, columnFamilyHandles), columnFamilyOptions, columnFamilyHandles.asScala)
      addRocksDB2allEverOpenedRocksDB(db.rocksDB)
      db
    } catch {
      case ex: Exception => throw new DBOpenException(s"$path, ${ex.getMessage}")
    }
  }

  def getTXDB(path: String,
            createIfMissing: Boolean = true,
            withBloomFilter: Boolean = true,
            isHDD: Boolean = false,
            useForImporter: Boolean = false,
            prefix: Int = 0,
              rocksDBConfigBuilder: RocksDBConfigBuilder = new RocksDBConfigBuilder(None)): RocksDBStorageTX = {

    checkDir(path)
    rocksDBConfigBuilder.init()
    val options = rocksDBConfigBuilder.getOptions()
    val dbOptions: DBOptions = new DBOptions(options)
    val columnFamilyOptions = new ColumnFamilyOptions(options)

    val columnFamilyNames: java.util.List[Array[Byte]] = RocksDB.listColumnFamilies(options, path)
    val columnFamilyDescriptors:java.util.List[ColumnFamilyDescriptor] = new java.util.ArrayList[ColumnFamilyDescriptor]
    columnFamilyNames.forEach(n=>columnFamilyDescriptors.add(new ColumnFamilyDescriptor(n, columnFamilyOptions)))
    if(columnFamilyDescriptors.size()==0) {
      columnFamilyDescriptors.add(new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, columnFamilyOptions))
    }
    val columnFamilyHandles = new java.util.ArrayList[ColumnFamilyHandle]()
    val transactionDBOptions = new TransactionDBOptions()
    transactionDBOptions.setTransactionLockTimeout(30000)
    try {
      val db = new RocksDBStorageTX(TransactionDB.open(dbOptions, transactionDBOptions, path, columnFamilyDescriptors, columnFamilyHandles), columnFamilyOptions, columnFamilyHandles.asScala)
      addRocksDB2allEverOpenedRocksDB(db.rocksDB)
      db
    } catch {
      case ex: Exception => throw new DBOpenException(s"$path, ${ex.getMessage}")
    }

  }

  def backupAllOpenedRocksDBs(dbName: String, backupPath: String, keepBackupsCount: Int) = {//TODO also backup plugins!!
    val internalVersion = java.time.Instant.now().toEpochMilli
    allEverOpenedRocksDBs.getOrElse(dbName, throw new Exception(s"$dbName should be opened before this backup action" )).foreach{
      case(rocksDbName: String, rocksDb: RocksDB) => {
        val targetPath = s"$backupPath/$dbName/$rocksDbName"
        FileUtils.forceMkdir(new File(targetPath))
        backupEnginePerform(targetPath, backupEngine => {
          backupEngine.createNewBackupWithMetadata(rocksDb, internalVersion.toString, false)
          backupEngine.purgeOldBackups(keepBackupsCount)
        })
      }
    }
  }

  def listBackupsOfAllOpenedRocksDBs(dbName: String, fromBackupPath: String): Map[String, Iterable[(BackupInfo, String, String)]] = { // Array[(backupInfo, dbName, nameSpace)]
    val backupInfos = allEverOpenedRocksDBs.getOrElse(dbName, throw new Exception(s"$dbName should be opened before this backup action" )).map{
      case (rocksDbName: String, rocksDb: RocksDB) => {
        val targetPath = s"$fromBackupPath/$dbName/$rocksDbName"
        backupEnginePerform(targetPath, backupEngine => {
          backupEngine.getBackupInfo().asScala.toArray.sortBy(_.appMetadata()).reverse.map((_, rocksDbName, dbName))
        }).asInstanceOf[Array[(BackupInfo, String, String)]]
      }
    }
    val backups4firstRocksDB = backupInfos.head
    val lengthOfBackups4firstRocksDB = backups4firstRocksDB.length
    backupInfos.foreach { bis => {
      if (bis.length != lengthOfBackups4firstRocksDB) throw new Exception("the number of backups across different rocksdbs are not consistent")
      collection.immutable.Range(0, lengthOfBackups4firstRocksDB).foreach(i =>
        if (bis(i)._1.appMetadata() != backups4firstRocksDB(i)._1.appMetadata()) throw new Exception("the versions of backups across different rocksdbs are not consistent")
      )
    }}
    backups4firstRocksDB.map(_._1.appMetadata()).zip(backupInfos.transpose).toMap
  }

  def restoreAllEverOpenedRocksDBs(dbName: String, fromBackupPath: String, version: String) = {
    val backups = listBackupsOfAllOpenedRocksDBs(dbName, fromBackupPath)
    val restoreOptions = new RestoreOptions(true)
    allEverOpenedRocksDBs.getOrElse(dbName, throw new Exception(s"$dbName should be opened before this backup action" )).foreach{
      case (_: String, rocksDb: RocksDB) => if (!rocksDb.isClosed) {rocksDb.close()}
    }//throw new Exception(s"cannot perform restore operations as the rocksdb named ${db.getName} is opened.") }
    val bis = backups.getOrElse(version, throw new Exception(s"Version $version not existed"))
//    allEverOpenedRocksDBs.values.foreach(rdb => {
//      rdb.flush(new FlushOptions().setWaitForFlush(true))
//      rdb.flushWal(true)
//    })
//    new File(PandaInstanceContext.getDataPath).renameTo(new File(PandaInstanceContext.getDataPath+s"_can_be_deleted_${System.currentTimeMillis()}"))
    bis.foreach { case (bi: BackupInfo, rocksDbName: String, dbName: String) =>
      backupEnginePerform(s"$fromBackupPath/$dbName/$rocksDbName", backupEngine => {
        val dbDir = s"${PandaInstanceContext.getDataPath}/$dbName/${rocksDbName}"
        // FileUtils.forceMkdir(new File(dbDir))
        backupEngine.restoreDbFromBackup(bi.backupId(), dbDir, dbDir, restoreOptions)
      })
    }
//    new File(restoringDir).renameTo(new File(PandaInstanceContext.getDataPath))
    restoreOptions.close()
  }

  private def backupEnginePerform(targetPath: String, func: BackupEngine => Any ): Any = {
    val env = Env.getDefault
    val beo = new BackupEngineOptions(targetPath).setBackupLogFiles(false)
    val be = BackupEngine.open(env, beo)
    val result = func(be)
    be.close()
    beo.close()
    env.close()
    result
  }

  private def addRocksDB2allEverOpenedRocksDB(rocksDB: RocksDB) = {
    val Array(dbName: String, rocksDbName: String) = rocksDB.getName.split("/").takeRight(2)
    allEverOpenedRocksDBs.getOrElse(dbName, {
      val lb = new ListBuffer[(String, RocksDB)]
      allEverOpenedRocksDBs.put(dbName, lb)
      lb
    }).append((rocksDbName, rocksDB))
  }
}
