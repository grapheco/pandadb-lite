package org.grapheco.pandadb.store.storage

import org.grapheco.pandadb.serializer.{BaseSerializer, NodeSerializer}
import org.rocksdb.{ColumnFamilyDescriptor, ColumnFamilyHandle, ColumnFamilyOptions, FlushOptions, RocksDB, WriteBatch, WriteOptions}

import java.util.concurrent.ConcurrentHashMap

class RocksDBStorage(val rocksDB: RocksDB, cfOptions:ColumnFamilyOptions, columnFamilyHandles:Seq[ColumnFamilyHandle]=Seq.empty) extends KeyValueDB {

  private val defaultHandler = rocksDB.getDefaultColumnFamily
  private val userColumnFamilyHandles = columnFamilyHandles.filter(x => !(x.getName.sameElements(defaultHandler.getName)))
  private val cfHandlers = new ConcurrentHashMap[Any, ColumnFamilyHandle]()

  userColumnFamilyHandles.foreach(handler => cfHandlers.put(BaseSerializer.decodeAny(handler.getName), handler))

  def getShards(): Array[Array[Byte]] = cfHandlers.values().toArray.map(_.asInstanceOf[ColumnFamilyHandle].getName)

  def getCFHandler(cf: Array[Byte]): ColumnFamilyHandle = {
    if (cf == null) return defaultHandler
    val cfValue = BaseSerializer.decodeAny(cf)
//    if (!cfValue.isInstanceOf[Int] && !cfValue.isInstanceOf[String]) throw new Exception("The name of ColumnFamily must be of int or string type")
    val handle: ColumnFamilyHandle = cfHandlers.getOrDefault(cfValue, null)
    if (handle != null) handle else synchronized {
      val handle: ColumnFamilyHandle = cfHandlers.getOrDefault(cfValue, null)
      if (handle != null) handle else {
        val newHandler: ColumnFamilyHandle = rocksDB.createColumnFamily(new ColumnFamilyDescriptor(cf, cfOptions))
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

      override def close(): Unit = iter.close()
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

      override def close(): Unit = iter.close()
    }
  }

  def flush(): Unit = rocksDB.flush(new FlushOptions)

  override def close(): Unit = {
    cfHandlers.values.toArray.foreach(_.asInstanceOf[ColumnFamilyHandle].close())
    defaultHandler.close()
    rocksDB.close()
  }
}
