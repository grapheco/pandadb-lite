package org.grapheco.pandadb.store.meta

import org.grapheco.pandadb.store.storage.{KeyValueDBTransaction, RocksDBStorageTX}
import org.grapheco.pandadb.store.transaction.{InternalTransaction, InternalTransactionalStore, TransactionConfig}

/**
 * @Author renhao
 * @Description:
 * @Data 2024/5/28 11:20
 * @Modified By:
 */
class RelationMetaStore(rocksDB: RocksDBStorageTX) extends InternalTransactionalStore {
  def beginTransaction(transactionConfig: TransactionConfig): RelationMetaStoreTransaction = {
    val metaDB = rocksDB.beginTransaction()
    RelationMetaStoreTransaction(metaDB, new RelationshipTypeNameStore(metaDB), new PropertyNameStore(metaDB))
  }
  def close(): Unit = rocksDB.close()
}

case class RelationMetaStoreTransaction(metaDB: KeyValueDBTransaction, relationshipTypeNameStore: RelationshipTypeNameStore
                                   ,propertyNameStore: PropertyNameStore) extends InternalTransaction{
  override def commit(): Unit = metaDB.commit()
  override def rollback: Unit = metaDB.rollback()
  override def close(): Unit = metaDB.close()
}