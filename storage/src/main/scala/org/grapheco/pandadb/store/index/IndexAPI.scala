package org.grapheco.pandadb.store.index

import org.grapheco.pandadb.serializer.{BaseSerializer, ByteUtils, KeyConverter}
import org.grapheco.pandadb.store.meta.DBNameMap
import org.grapheco.pandadb.store.storage.{RocksDBStorageFactory, RocksDBStorageTX}
import org.grapheco.pandadb.store.transaction.{InternalTransaction, InternalTransactionalStore, TransactionConfig}

class IndexAPI(metaDBPath: String, metaDBConfigPath: String, indexDBPath: String, indexDBConfigPath: String) extends InternalTransactionalStore {
  def this(dbPath: String, rocksdbCfgPath: String = "default") {
    this(s"${dbPath}/${DBNameMap.indexMetaDB}", rocksdbCfgPath, s"${dbPath}/${DBNameMap.indexDB}", rocksdbCfgPath)
  }

  private val indexMetaDB = RocksDBStorageFactory.getTXDB(metaDBPath)
  private val indexMetaStore = new IndexMetaStore(indexMetaDB)
  private val indexDB = RocksDBStorageFactory.getTXDB(indexDBPath)
  private val indexStore = new IndexStore(indexDB)

  def getDBS(): Map[String, RocksDBStorageTX] = Map("indexDB"->indexDB, "indexMetaDB"-> indexMetaDB)

  override def beginTransaction(transactionConfig: TransactionConfig): IndexTransaction =
    new IndexTransaction(indexMetaStore.beginTransaction(transactionConfig), indexStore.beginTransaction(transactionConfig))
  override def close(): Unit = {
    indexMetaStore.close()
    indexStore.close()
  }
}

class IndexTransaction(indexMetaStoreTransaction: IndexMetaStoreTransaction, indexStore: IndexStoreTransaction)
extends InternalTransaction{

  type IndexId   = Long
  private val indexMetaStore = indexMetaStoreTransaction.indexMetaStoreAPI
  private val indexIdGenerator = indexMetaStoreTransaction.idGenerator

  override def commit(): Unit = {
    indexMetaStoreTransaction.commit()
    indexStore.commit()
  }

  override def rollback(): Unit = {
    indexMetaStoreTransaction.rollback()
    indexStore.rollback()
  }

  override def close(): Unit = {
    indexMetaStoreTransaction.close()
    indexStore.close()
  }

  def getPandaDBIndexId(): Long = indexIdGenerator.nextId()

  def getIndexMetaStore(): IndexMetaStoreAPI = indexMetaStore

  def insertIndexRecord(indexId: IndexId, data: Array[Byte], id: Long): Unit = {
    indexStore.set(indexId, IndexEncoder.typeCode(data), data, id)
  }

  def insertIndexRecordBatch(indexId: IndexId, data: Iterator[(Array[Byte], Long)]): Unit =
    indexStore.set(indexId, data)

  def updateIndexRecord(indexId: IndexId, value: Array[Byte], id: Long, newValue: Array[Byte]): Unit = {
    indexStore.update(indexId, IndexEncoder.typeCode(value), value,
      id, IndexEncoder.typeCode(newValue), newValue)
  }

  def deleteIndexRecord(indexId: IndexId, value: Array[Byte], id: Long): Unit ={
    indexStore.delete(indexId, IndexEncoder.typeCode(value), value, id)
  }

  def dropIndex(id: IndexId): Unit = {
    indexStore.deleteRange(id)
  }


  def findByPrefix(prefix: Array[Byte]): Iterator[Long] = {
    val iter = indexStore.newIterator()
    iter.seek(prefix)
    new Iterator[Long] (){
      override def hasNext: Boolean = {
        val booblean = iter.isValid && iter.key().startsWith(prefix)
        if(!booblean) iter.close()
        booblean
      }

      override def next(): Long = {
        val key = iter.key()
        val id = ByteUtils.getLong(key, key.length-8)
        iter.next()
        id
      }
    }
  }

  def find(indexId: IndexId, value: Array[Byte]): Iterator[Long] =
    findByPrefix(KeyConverter.toIndexKey(indexId, IndexEncoder.typeCode(value), value))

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
    val iter = indexStore.newIterator()
    iter.seekForPrev(endPrefix)
    val endKey = iter.key()
    iter.seek(startPrefix)
    new Iterator[Long] (){
      var end = false
      override def hasNext: Boolean = {
        val booblean = iter.isValid && iter.key().startsWith(typePrefix) && !end
        if(!booblean) iter.close()
        booblean
      }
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
        BaseSerializer.encodeAny(string)))

  def findIntegerRange(indexId: IndexId,
                       startValue: Long = Long.MinValue,
                       endValue: Long = Long.MaxValue,
                       startClosed: Boolean = false,
                       endClosed: Boolean = false): Iterator[Long] =
    findRange(indexId, IndexEncoder.INTEGER_CODE, BaseSerializer.encodeAny(startValue), BaseSerializer.encodeAny(endValue), startClosed, endClosed)

  def findFloatRange(indexId: IndexId,
                     startValue: Double = Double.MinValue,
                     endValue: Double = Double.MinValue,
                     startClosed: Boolean = false,
                     endClosed: Boolean = false): Iterator[Long] =
    findRange(indexId, IndexEncoder.FLOAT_CODE, BaseSerializer.encodeAny(startValue), BaseSerializer.encodeAny(endValue), startClosed, endClosed)
}
