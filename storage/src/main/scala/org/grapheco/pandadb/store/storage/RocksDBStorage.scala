package org.grapheco.pandadb.store.storage

import org.apache.commons.io.FileUtils
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.exception.ConfigException
import org.grapheco.pandadb.serializer.{BaseSerializer, NodeSerializer}
import org.grapheco.pandadb.util.Logging
import org.rocksdb._

import java.io.File
import java.util.concurrent.ConcurrentHashMap
import scala.collection.JavaConverters._
import scala.collection.mutable

object RocksDBStorage extends Logging{
  RocksDB.loadLibrary()

  val options: Options = new Options()
  val tableConfig = new BlockBasedTableConfig()
  private val restoreOptions = new RestoreOptions(false)
  private val restoringDir = s"${PandaInstanceContext.getDataPath}_restoring"

  tableConfig.setFilterPolicy(new BloomFilter(15, false))
    .setBlockSize(16L * 1024L)
    .setBlockCache(new LRUCache(1024L * 1024L * 1024L))

  options.setTableFormatConfig(tableConfig)
    .setCreateIfMissing(true)
    .setCompressionType(CompressionType.LZ4_COMPRESSION)
    .setCompactionStyle(CompactionStyle.LEVEL)
    .setDisableAutoCompactions(false) // true will invalid the compaction trigger, maybe
    .setOptimizeFiltersForHits(false) // true will not generate BloomFilter for L0.
    .setMaxBackgroundJobs(4)
    .setMaxWriteBufferNumber(8)
    .setSkipCheckingSstFileSizesOnDbOpen(true)
    .setLevelCompactionDynamicLevelBytes(true)
    .setAllowConcurrentMemtableWrite(true)
    .setCompactionReadaheadSize(2 * 1024 * 1024L)
    .setMaxOpenFiles(-1)
    .setUseDirectIoForFlushAndCompaction(true) // maybe importer use
    .setWriteBufferSize(256L * 1024L * 1024L)
    .setMinWriteBufferNumberToMerge(2) // 2 or 3 better performance
    .setLevel0FileNumCompactionTrigger(10) // level0 file num = 10, compression l0->l1 start.(invalid, why???);level0 size=256M * 3 * 10 = 7G
    .setLevel0SlowdownWritesTrigger(20)
    .setLevel0StopWritesTrigger(40)
    .setMaxBytesForLevelBase(256L * 1024L * 1024L * 2 * 10L) // total size of level1(same as level0)
    .setMaxBytesForLevelMultiplier(10)
    .setTargetFileSizeBase(256L * 1024L * 1024L) // maxBytesForLevelBase / 10 or 15
    .setTargetFileSizeMultiplier(2)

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
              rocksdbConfigPath: String = "default"): RocksDBStorage = {

    checkDir(path)

    val db = if (rocksdbConfigPath == "default") {
      logger.debug("use default setting")

      val dbOptions: DBOptions = new DBOptions(options)

      val columnFamilyNames: java.util.List[Array[Byte]] = RocksDB.listColumnFamilies(options, path)
      val columnFamilyDescriptors:java.util.List[ColumnFamilyDescriptor] = new java.util.ArrayList[ColumnFamilyDescriptor]
      columnFamilyNames.forEach(n=>columnFamilyDescriptors.add(new ColumnFamilyDescriptor(n)))
      if(columnFamilyDescriptors.size()==0) {
        columnFamilyDescriptors.add(new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY))
      }
      val columnFamilyHandles = new java.util.ArrayList[ColumnFamilyHandle]()
//      try {
        new RocksDBStorage(RocksDB.open(dbOptions, path, columnFamilyDescriptors, columnFamilyHandles), columnFamilyHandles.asScala)
//      } catch {
//        case ex: Exception => throw new DBOpenException(s"$path, ${ex.getMessage}")
//      }

    } else {
      logger.debug("read setting file")
      val rocksFile = new File(rocksdbConfigPath)
      if (!rocksFile.exists()) throw new ConfigException("rocksdb config file not exist...")
      val options = new RocksDBConfigBuilder(rocksFile).getOptions()
      new RocksDBStorage(RocksDB.open(options, path))
    }
    allOpenedRocksDBs += db.rocksDB
    db
  }

  def getTXDB(path: String,
            createIfMissing: Boolean = true,
            withBloomFilter: Boolean = true,
            isHDD: Boolean = false,
            useForImporter: Boolean = false,
            prefix: Int = 0,
            rocksdbConfigPath: String = "default"): RocksDBStorageTX = {

    checkDir(path)

    val db = if (rocksdbConfigPath == "default") {
      logger.debug("use default setting")

      val dbOptions: DBOptions = new DBOptions(options)

      val columnFamilyNames: java.util.List[Array[Byte]] = RocksDB.listColumnFamilies(options, path)
      val columnFamilyDescriptors:java.util.List[ColumnFamilyDescriptor] = new java.util.ArrayList[ColumnFamilyDescriptor]
      columnFamilyNames.forEach(n=>columnFamilyDescriptors.add(new ColumnFamilyDescriptor(n)))
      if(columnFamilyDescriptors.size()==0) {
        columnFamilyDescriptors.add(new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY))
      }
      val columnFamilyHandles = new java.util.ArrayList[ColumnFamilyHandle]()
      val transactionDBOptions = new TransactionDBOptions()
      transactionDBOptions.setTransactionLockTimeout(30000)
//      try {
        new RocksDBStorageTX(TransactionDB.open(dbOptions, transactionDBOptions, path, columnFamilyDescriptors, columnFamilyHandles), columnFamilyHandles.asScala)
//      } catch {
//        case ex: Exception => throw new DBOpenException(s"$path, ${ex.getMessage}")
//      }

    } else {
      logger.debug("read setting file")
      val rocksFile = new File(rocksdbConfigPath)
      if (!rocksFile.exists()) throw new ConfigException("rocksdb config file not exist...")
      val options = new RocksDBConfigBuilder(rocksFile).getOptions()
      val transactionDBOptions = new TransactionDBOptions()
      transactionDBOptions.setTransactionLockTimeout(30000)
      val db = TransactionDB.open(options, transactionDBOptions, path)
      new RocksDBStorageTX(db)
    }
    allOpenedRocksDBs += db.rocksDB
    db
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

class RocksDBStorage(val rocksDB: RocksDB, columnFamilyHandles:Seq[ColumnFamilyHandle]=Seq.empty) extends KeyValueDB {
  private val defaultHandler = rocksDB.getDefaultColumnFamily
  private val userColumnFamilyHandles = columnFamilyHandles.filter(x => !(x.getName.sameElements(defaultHandler.getName)))
  private val cfHandlers = new ConcurrentHashMap[Any, ColumnFamilyHandle]()

  userColumnFamilyHandles.foreach(handler => cfHandlers.put(BaseSerializer.decodeAny(handler.getName), handler))

  def getShards(): Array[Array[Byte]] = cfHandlers.values().toArray.map(_.asInstanceOf[ColumnFamilyHandle].getName)

  def getCFHandler(cf: Array[Byte]): ColumnFamilyHandle = {
    if (cf == null) return defaultHandler
    val cfValue = BaseSerializer.decodeAny(cf)
    if (!cfValue.isInstanceOf[Int] && !cfValue.isInstanceOf[String]) throw new Exception("The name of ColumnFamily must be of int or string type")
    val handle: ColumnFamilyHandle = cfHandlers.getOrDefault(cfValue, null)
    if (handle != null) handle else synchronized {
      val handle: ColumnFamilyHandle = cfHandlers.getOrDefault(cfValue, null)
      if (handle != null) handle else {
        val newHandler: ColumnFamilyHandle = rocksDB.createColumnFamily(new ColumnFamilyDescriptor(cf))
        cfHandlers.put(cfValue, newHandler)
        newHandler
      }
    }
  }

  override def get(key: Array[Byte], shardKey: Array[Byte] = null): Array[Byte] = {
    rocksDB.get(getCFHandler(shardKey), key)
  }

  def compactRange(start: Array[Byte], end: Array[Byte], shardKey: Array[Byte] = null): Unit = {
    rocksDB.compactRange(getCFHandler(shardKey), start, end)
  }

  override def put(key: Array[Byte], value: Array[Byte], shardKey: Array[Byte] = null): Unit = rocksDB.put(getCFHandler(shardKey), key, value)

  def write(option: Any, batch: Any): Unit = rocksDB.write(option.asInstanceOf[WriteOptions], batch.asInstanceOf[WriteBatch])

  def deleteShard(shardKey: Array[Byte]): Unit = {
    val handler = getCFHandler(shardKey)
    rocksDB.dropColumnFamily(handler)
    rocksDB.destroyColumnFamilyHandle(handler)
    cfHandlers.remove(NodeSerializer.decodeShardKey2LabelId(shardKey))
    getCFHandler(shardKey)
  }

  override def delete(key: Array[Byte], shardKey: Array[Byte] = null): Unit = rocksDB.delete(getCFHandler(shardKey), key)

  override def deleteRange(key1: Array[Byte], key2: Array[Byte], shardKey: Array[Byte] = null): Unit = {
    rocksDB.deleteRange(getCFHandler(shardKey), key1, key2)
    rocksDB.compactRange(getCFHandler(shardKey), null, null)
  }

  override def newIterator(): KeyValueIterator = {
    val iter = rocksDB.newIterator()
    new KeyValueIterator {
      override def isValid: Boolean = iter.isValid

      override def seek(key: Array[Byte]): Unit = iter.seek(key)

      override def seekToFirst(): Unit = iter.seekToFirst()

      override def seekToLast(): Unit = iter.seekToLast()

      override def seekForPrev(key: Array[Byte]): Unit = iter.seekForPrev(key)

      override def next(): Unit = iter.next()

      override def prev(): Unit = iter.prev()

      override def key(): Array[Byte] = iter.key()

      override def value(): Array[Byte] = iter.value()
    }
  }

  override def newIterator(shardKey: Array[Byte]): KeyValueIterator = {
    val iter = rocksDB.newIterator(getCFHandler(shardKey))
    new KeyValueIterator {
      override def isValid: Boolean = iter.isValid

      override def seek(key: Array[Byte]): Unit = iter.seek(key)

      override def seekToFirst(): Unit = iter.seekToFirst()

      override def seekToLast(): Unit = iter.seekToLast()

      override def seekForPrev(key: Array[Byte]): Unit = iter.seekForPrev(key)

      override def next(): Unit = iter.next()

      override def prev(): Unit = iter.prev()

      override def key(): Array[Byte] = iter.key()

      override def value(): Array[Byte] = iter.value()
    }
  }

  def flush(): Unit = rocksDB.flush(new FlushOptions)

  override def close(): Unit = {
    cfHandlers.values.toArray.foreach(_.asInstanceOf[ColumnFamilyHandle].close())
    defaultHandler.close()
    rocksDB.close()
  }
}