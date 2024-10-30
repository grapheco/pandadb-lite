package org.grapheco.pandadb.store.index

import org.grapheco.pandadb.serializer.KeyConverter
import org.grapheco.pandadb.serializer.KeyConverter.{IndexId, NodeId}
import org.grapheco.pandadb.store.storage.{KeyValueDBTransaction, KeyValueIterator, RocksDBStorageTX}
import org.grapheco.pandadb.store.transaction.{InternalTransaction, InternalTransactionalStore, TransactionConfig}
import org.grapheco.pandadb.util.Logging
import org.rocksdb.{WriteBatch, WriteOptions}

class IndexStore(rocksDB: RocksDBStorageTX) extends InternalTransactionalStore {

  override def beginTransaction(transactionConfig: TransactionConfig): IndexStoreTransaction = {
    new IndexStoreTransaction(db = rocksDB.beginTransaction(transactionConfig))
  }

  override def close(): Unit = rocksDB.close()
}

class IndexStoreTransaction (db: KeyValueDBTransaction) extends InternalTransaction with Logging {

  /**
   * Single Column Index:
   * ╔══════════════════════════════════════════╗
   * ║                   key                    ║
   * ╠═════════╦══════════╦══════════╦══════════╣
   * ║ indexId ║ typeCode ║  value   ║  nodeId  ║
   * ╚═════════╩══════════╩══════════╩══════════╝
   */

  override def commit(): Unit = db.commit()

  override def rollback(): Unit = db.rollback()

  override def close(): Unit = db.close()

  def set(indexId: IndexId, typeCode: Byte, value: Array[Byte], nodeId: NodeId): Unit = {
    db.put(KeyConverter.toIndexKey(indexId, typeCode, value, nodeId), Array.emptyByteArray)
  }

  def set(indexId: IndexId, data: Iterator[(Array[Byte], Long)]): Unit = {
    val batch = new WriteBatch()
    var i = 1
    while (data.hasNext) {
      val d = data.next()
      batch.put(
        KeyConverter.toIndexKey(indexId, IndexEncoder.typeCode(d._1), d._1, d._2),
        Array.emptyByteArray)
      if (i % 100000 == 0) {
        db.write(batch)
        batch.clear()
      }
      i += 1
    }
    db.write(batch)
    batch.clear()
    batch.close()
  }

  def delete(indexId: IndexId, typeCode: Byte, value: Array[Byte], nodeId: NodeId): Unit =
    db.delete(KeyConverter.toIndexKey(indexId, typeCode, value, nodeId))


  def deleteRange(indexId: IndexId): Unit = {
    db.deleteRange(KeyConverter.toIndexKey(indexId, 0, Array.emptyByteArray, 0.toLong),
      KeyConverter.toIndexKey(indexId, Byte.MaxValue, Array.emptyByteArray, -1.toLong))
  }

  def update(indexId: IndexId, typeCode: Byte, value: Array[Byte],
             nodeId: NodeId, newTypeCode: Byte, newValue: Array[Byte]): Unit = {
    delete(indexId, typeCode, value, nodeId)
    set(indexId, newTypeCode, newValue, nodeId)
  }

  def newIterator(): KeyValueIterator = {
    db.newIterator(keepAlive = true)
  }

}
