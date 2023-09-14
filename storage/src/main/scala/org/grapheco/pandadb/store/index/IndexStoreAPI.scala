package org.grapheco.pandadb.store.index

import org.grapheco.pandadb.serializer.{ByteUtils, KeyConverter}
import org.grapheco.pandadb.store.meta.{DBNameMap, IdGenerator}
import org.grapheco.pandadb.store.storage.RocksDBStorage
import org.grapheco.pandadb.store.node.{NodeStoreSPI, StoredNodeWithProperty}

class IndexStoreAPI(metaDBPath: String, metaDBConfigPath: String, indexDBPath: String, indexDBConfigPath: String) {

  type IndexId   = Long

  private val metaDB = RocksDBStorage.getDB(metaDBPath, rocksdbConfigPath = metaDBConfigPath)
  private val indexMetaStore = new IndexMetaStore(metaDB)
  private val indexDB = RocksDBStorage.getDB(indexDBPath, rocksdbConfigPath = indexDBConfigPath)
  private val indexStore = new IndexStore(indexDB)

  def this(dbPath: String, rocksdbCfgPath: String = "default") {
    this(s"${dbPath}/${DBNameMap.indexMetaDB}", rocksdbCfgPath, s"${dbPath}/${DBNameMap.indexDB}", rocksdbCfgPath)
  }

  private val indexIdGenerator = new IdGenerator(metaDB, 200)

  def getPandaDBIndexId(): Long = indexIdGenerator.nextId()

  def getIndexMetaStore(): IndexMetaStore ={
    indexMetaStore
  }

  def insertIndexRecord(indexId: IndexId, data: Any, id: Long): Unit = {
    indexStore.set(indexId, IndexEncoder.typeCode(data), IndexEncoder.encode(data), id)
  }

  def insertIndexRecordBatch(indexId: IndexId, data: Iterator[(Any, Long)]): Unit =
    indexStore.set(indexId, data)

  def updateIndexRecord(indexId: IndexId, value: Any, id: Long, newValue: Any): Unit = {
    indexStore.update(indexId, IndexEncoder.typeCode(value), IndexEncoder.encode(value),
      id, IndexEncoder.typeCode(newValue), IndexEncoder.encode(newValue))
  }

  def deleteIndexRecord(indexId: IndexId, value: Any, id: Long): Unit ={
    indexStore.delete(indexId, IndexEncoder.typeCode(value), IndexEncoder.encode(value), id)
  }

  def dropIndex(id: IndexId): Unit = {
    indexStore.deleteRange(id)
  }


  def findByPrefix(prefix: Array[Byte]): Iterator[Long] = {
    val iter = indexDB.newIterator()
    iter.seek(prefix)
    new Iterator[Long] (){
      override def hasNext: Boolean =
        iter.isValid && iter.key().startsWith(prefix)

      override def next(): Long = {
        val key = iter.key()
        val id = ByteUtils.getLong(key, key.length-8)
        iter.next()
        id
      }
    }
  }

  def find(indexId: IndexId, value: Any): Iterator[Long] =
    findByPrefix(KeyConverter.toIndexKey(indexId, IndexEncoder.typeCode(value), IndexEncoder.encode(value)))

  private def findRange(indexId:IndexId,
                        valueType: Byte,
                        startValue: Array[Byte],
                        endValue: Array[Byte],
                        startClosed: Boolean,
                        endClosed: Boolean): Iterator[Long] = {
    val startTail = if(startClosed) 0 else -1
    val endTail = if(endClosed) -1 else 0
    val typePrefix  = KeyConverter.toIndexKey(indexId, valueType)
    val startPrefix = KeyConverter.toIndexKey(indexId, valueType, startValue, startTail.toLong)
    val endPrefix   = KeyConverter.toIndexKey(indexId, valueType, endValue, endTail.toLong)
    val iter = indexDB.newIterator()
    iter.seekForPrev(endPrefix)
    val endKey = iter.key()
    iter.seek(startPrefix)
    new Iterator[Long] (){
      var end = false
      override def hasNext: Boolean = iter.isValid && iter.key().startsWith(typePrefix) && !end
      override def next(): Long = {
        val key = iter.key()
        end = key.startsWith(endKey)
        val id = ByteUtils.getLong(key, key.length-8)
        iter.next()
        id
      }
    }
  }

  def findStringStartWith(indexId: IndexId, string: String): Iterator[Long] =
    findByPrefix(
      KeyConverter.toIndexKey(
        indexId,
        IndexEncoder.STRING_CODE,
        IndexEncoder.encode(string).take(string.getBytes().length / 8 + string.getBytes().length)))

  def findIntegerRange(indexId: IndexId,
                       startValue: Long = Long.MinValue,
                       endValue: Long = Long.MaxValue,
                       startClosed: Boolean = false,
                       endClosed: Boolean = false): Iterator[Long] =
    findRange(indexId, IndexEncoder.INTEGER_CODE, IndexEncoder.encode(startValue), IndexEncoder.encode(endValue), startClosed, endClosed)

  def findFloatRange(indexId: IndexId,
                     startValue: Double = Double.MinValue,
                     endValue: Double = Double.MinValue,
                     startClosed: Boolean = false,
                     endClosed: Boolean = false): Iterator[Long] =
    findRange(indexId, IndexEncoder.FLOAT_CODE, IndexEncoder.encode(startValue), IndexEncoder.encode(endValue), startClosed, endClosed)

  def close(): Unit = {
    indexDB.close()
    metaDB.close()
  }
}
