package org.grapheco.pandadb.store.storage

import org.grapheco.pandadb.exception.{ConfigException, DBOpenException, PandaDBException}
import org.grapheco.pandadb.serializer.NodeSerializer
import org.grapheco.pandadb.util.Logging
import org.rocksdb._

import java.io.File
import java.util.concurrent.ConcurrentHashMap
import scala.collection.JavaConverters._

object RocksDBStorage extends Logging{
  RocksDB.loadLibrary()

  def getDB(path: String,
            createIfMissing: Boolean = true,
            withBloomFilter: Boolean = true,
            isHDD: Boolean = false,
            useForImporter: Boolean = false,
            prefix: Int = 0,
            rocksdbConfigPath: String = "default"): KeyValueDB = {

    val dir = new File(path)
    if (!dir.exists()) {
      dir.mkdirs()
    }
    if (dir.exists && !dir.isDirectory)
      throw new IllegalStateException("Invalid db path, it's a regular file: " + path)

    if (rocksdbConfigPath == "default") {
      logger.debug("use default setting")
      val options: Options = new Options()
      val tableConfig = new BlockBasedTableConfig()

      tableConfig.setFilterPolicy(new BloomFilter(15, false))
        .setBlockSize(16L * 1024L)
        .setBlockCache(new LRUCache(1024L * 1024L * 1024L))

      options.setTableFormatConfig(tableConfig)
        .setCreateIfMissing(createIfMissing)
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

      val dbOptions: DBOptions = new DBOptions(options)

      val columnFamilyNames: java.util.List[Array[Byte]] = RocksDB.listColumnFamilies(options, path)
      val columnFamilyDescriptors:java.util.List[ColumnFamilyDescriptor] = new java.util.ArrayList[ColumnFamilyDescriptor]
      columnFamilyNames.forEach(n=>columnFamilyDescriptors.add(new ColumnFamilyDescriptor(n)))
      if(columnFamilyDescriptors.size()==0) {
        columnFamilyDescriptors.add(new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY))
      }
      val columnFamilyHandles = new java.util.ArrayList[ColumnFamilyHandle]()
      try {
        new RocksDBStorage(RocksDB.open(dbOptions, path, columnFamilyDescriptors, columnFamilyHandles), columnFamilyHandles.asScala)
      } catch {
        case ex: Exception => throw new DBOpenException(s"$path, ${ex.getMessage}")
      }

    } else {
      logger.debug("read setting file")
      val rocksFile = new File(rocksdbConfigPath)
      if (!rocksFile.exists()) throw new ConfigException("rocksdb config file not exist...")
      val options = new RocksDBConfigBuilder(rocksFile).getOptions()
      val db = RocksDB.open(options, path)
      new RocksDBStorage(db)
    }
  }
}

class RocksDBStorage(val rocksDB: RocksDB, columnFamilyHandles:Seq[ColumnFamilyHandle]=Seq.empty) extends KeyValueDB {

  private val defaultHandler = rocksDB.getDefaultColumnFamily
  private val cfHandlers = new ConcurrentHashMap[Int, ColumnFamilyHandle]()
  columnFamilyHandles.foreach(handler=> cfHandlers.put(NodeSerializer.decodeShardKey(handler.getName), handler))

  override def getShards(): Array[Array[Byte]] = {
    cfHandlers.values.toArray.map(_.asInstanceOf[ColumnFamilyHandle].getName).toArray
      .filter(x=> !x.sameElements(Array(100,101,102,97,117,108,116))) //filter defaultHandler
  }

  override def getCFHandler(cf: Array[Byte]): ColumnFamilyHandle ={
    if(cf==null) return defaultHandler
    val cfLabel = NodeSerializer.decodeShardKey(cf)
    synchronized{
      val handle: ColumnFamilyHandle = cfHandlers.getOrDefault(cfLabel, null)
      if (handle != null) handle else {
        val handler: ColumnFamilyHandle = rocksDB.createColumnFamily(new ColumnFamilyDescriptor(cf))
        cfHandlers.put(cfLabel, handler)
        handler
      }
    }
  }

  override def get(key: Array[Byte], shardKey: Array[Byte]=null): Array[Byte] = {
    rocksDB.get(getCFHandler(shardKey), key)
  }

  override def compactRange(start:Array[Byte], end:Array[Byte], shardKey: Array[Byte]=null): Unit ={
     rocksDB.compactRange(getCFHandler(shardKey), start, end)
  }

  override def put(key: Array[Byte], value: Array[Byte], shardKey: Array[Byte]=null): Unit = rocksDB.put(getCFHandler(shardKey), key, value)

  override def write(option: Any, batch: Any): Unit = rocksDB.write(option.asInstanceOf[WriteOptions], batch.asInstanceOf[WriteBatch])

  override def deleteShard(shardKey: Array[Byte]): Unit = {
    val handler = getCFHandler(shardKey)
    rocksDB.dropColumnFamily(handler )
    rocksDB.destroyColumnFamilyHandle(handler)
    cfHandlers.remove(NodeSerializer.decodeShardKey(shardKey))
    getCFHandler(shardKey)
  }

  override def delete(key: Array[Byte], shardKey: Array[Byte]=null): Unit = rocksDB.delete(getCFHandler(shardKey), key)

  override def deleteRange(key1: Array[Byte], key2: Array[Byte], shardKey: Array[Byte]=null): Unit = {
    rocksDB.deleteRange(getCFHandler(shardKey), key1, key2)
    rocksDB.compactRange(getCFHandler(shardKey),null,null)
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

  override def flush(): Unit = rocksDB.flush(new FlushOptions)

  override def close(): Unit = {
    cfHandlers.values.toArray.foreach(_.asInstanceOf[ColumnFamilyHandle].close())
    defaultHandler.close()
    rocksDB.close()
  }
}
