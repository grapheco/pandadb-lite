package org.grapheco.pandadb.store.storage

import org.apache.commons.io.FileUtils
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.exception.DBOpenException
import org.grapheco.pandadb.util.Logging
import org.rocksdb._

import java.io.File
import java.util.concurrent.ConcurrentHashMap
import scala.collection.JavaConverters._
import scala.collection.mutable

object RocksDBStorageFactory extends Logging{
  RocksDB.loadLibrary()

  private val restoreOptions = new RestoreOptions(false)
  private val restoringDir = s"${PandaInstanceContext.getDataPath}_restoring"

  val allOpenedRocksDBs: mutable.MutableList[RocksDB] = mutable.MutableList.empty // db and db's namespace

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
      allOpenedRocksDBs += db.rocksDB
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
      allOpenedRocksDBs += db.rocksDB
      db
    } catch {
      case ex: Exception => throw new DBOpenException(s"$path, ${ex.getMessage}")
    }

  }

  def backupAllOpenedRocksDBs(backupPath: String, keepBackupsCount: Int) = {
    val internalVersion = java.time.Instant.now().toEpochMilli
    allOpenedRocksDBs.foreach{ db: RocksDB => {
      val Array(nameSpace: String, dbName: String) = db.getName.split("/").takeRight(2)
      val targetPath = s"$backupPath/$nameSpace/$dbName"
      FileUtils.forceMkdir(new File(targetPath))
      val backupEngine = BackupEngine.open(Env.getDefault, new BackupEngineOptions(targetPath))
      backupEngine.createNewBackupWithMetadata(db, internalVersion.toString, true)
      backupEngine.purgeOldBackups(keepBackupsCount)//TODO make it a param
      backupEngine.close()
    }}
  }

  def listBackupsOfAllOpenedRocksDBs(fromBackupPath: String): Map[String, mutable.MutableList[(BackupInfo, String, String)]] = { // Array[(backupInfo, dbName, nameSpace)]
    val backupInfos = allOpenedRocksDBs.map(db => {
      val Array(nameSpace: String, dbName: String) = db.getName.split("/").takeRight(2)
      val targetPath = s"$fromBackupPath/$nameSpace/$dbName"
      val backupEngine = BackupEngine.open(Env.getDefault, new BackupEngineOptions(targetPath))
      val bis = backupEngine.getBackupInfo().asScala.toArray.sortBy(_.appMetadata()).reverse.map((_, dbName, nameSpace))
      backupEngine.close()
      bis
    })
    val backups4firstRocksDB = backupInfos(0)
    val lengthOfBackups4firstRocksDB = backups4firstRocksDB.length
    backupInfos.foreach { bi => {
      if (bi.length != lengthOfBackups4firstRocksDB) throw new Exception("the number of backups across different rocksdbs are not consistency")
      collection.immutable.Range(0, lengthOfBackups4firstRocksDB).foreach(i =>
        if (bi(i)._1.appMetadata() != backups4firstRocksDB(i)._1.appMetadata()) throw new Exception("the versions of backups across different rocksdbs are not consistency")
      )
    }
    }
    backups4firstRocksDB.map(_._1.appMetadata()).zip(backupInfos.transpose).toMap
  }

  def restoreAllEverOpenedRocksDBs(fromBackupPath: String, version: String) = {
    val backups = listBackupsOfAllOpenedRocksDBs(fromBackupPath)
//    allOpenedRocksDBs.foreach { db: RocksDB => if (!db.isClosed) throw new Exception(s"cannot perform restore operations as the rocksdb named ${db.getName} is opened.") }
    backups.getOrElse(version, throw new Exception(s"Version $version not existed")).foreach { case (bi: BackupInfo, dbName: String, nameSpace: String) =>
      val backupEngine = BackupEngine.open(Env.getDefault, new BackupEngineOptions(s"${fromBackupPath}/$nameSpace/${dbName}"))
      val dbDir = s"$restoringDir/$nameSpace/${dbName}"
      FileUtils.forceMkdir(new File(dbDir))
      backupEngine.restoreDbFromBackup(bi.backupId(), dbDir, dbDir, restoreOptions)
      backupEngine.close()
    }
    FileUtils.moveDirectoryToDirectory(new File(PandaInstanceContext.getDataPath), new File(PandaInstanceContext.getDataPath+"_can_be_deleted"), true)
    FileUtils.moveDirectoryToDirectory(new File(restoringDir), new File(PandaInstanceContext.getDataPath), true)
  }
}
