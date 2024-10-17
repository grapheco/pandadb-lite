package org.grapheco.pandadb.store.meta

import org.grapheco.pandadb.store.storage.{KeyValueDBTransaction, RocksDBStorageTX}
import org.grapheco.pandadb.store.transaction.{InternalTransaction, InternalTransactionalStore, TransactionConfig}

/**
 * @Author renhao
 * @Description:
 * @Data 2024/5/28 11:19
 * @Modified By:
 */
class NodeMetaStore(rocksDB: RocksDBStorageTX) extends InternalTransactionalStore {
  def beginTransaction(transactionConfig: TransactionConfig): NodeMetaStoreTransaction = {
    val metaDB = rocksDB.beginTransaction()
    NodeMetaStoreTransaction(metaDB, new NodeLabelNameStore(metaDB), new PropertyNameStore(metaDB))
  }
  def close(): Unit = rocksDB.close()
}

case class NodeMetaStoreTransaction(metaDB: KeyValueDBTransaction, nodeLabelNameStore: NodeLabelNameStore
                                   ,propertyNameStore: PropertyNameStore) extends InternalTransaction{
  override def commit(): Unit = metaDB.commit()
  override def rollback: Unit = metaDB.rollback()
  override def close(): Unit = metaDB.close()
}
