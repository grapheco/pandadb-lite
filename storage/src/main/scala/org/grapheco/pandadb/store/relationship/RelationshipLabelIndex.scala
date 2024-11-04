package org.grapheco.pandadb.store.relationship

import org.grapheco.pandadb.serializer.BaseSerializer
import org.grapheco.pandadb.store.meta.IdGenerator
import org.grapheco.pandadb.store.meta.TypeManager._
import org.grapheco.pandadb.store.storage.{KeyValueDBTransaction, RocksDBStorageTX}
import org.grapheco.pandadb.store.transaction.{InternalTransaction, InternalTransactionalStore, TransactionConfig}

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 12:42 下午 2022/2/4
 * @Modified By:
 */
class RelationshipLabelIndex(rocksDB: RocksDBStorageTX) extends InternalTransactionalStore {
  def beginTransaction(transactionConfig: TransactionConfig): RelationshipLabelStoreTX = {
    val relLabelDb = rocksDB.beginTransaction(transactionConfig)
    RelationshipLabelStoreTX(relLabelDb, new RelationshipLabelIndexTX(relLabelDb), new IdGenerator(relLabelDb, 200))
  }
  def close(): Unit = rocksDB.close()
}

case class  RelationshipLabelStoreTX(relLabelDb: KeyValueDBTransaction,relationshipLabelIndexTX:RelationshipLabelIndexTX
                                     , relationIdGenerator: IdGenerator) extends InternalTransaction{

  override def commit(): Unit = relLabelDb.commit()

  override def rollback(): Unit = relLabelDb.rollback()

  override def close(): Unit = relLabelDb.close()
}

class RelationshipLabelIndexTX(db:KeyValueDBTransaction){
  def set(labelId: TypeId, relId: RelationshipId): Unit = db.put(BaseSerializer.encodeLong(relId), BaseSerializer.encodeInt(labelId))

  def delete(relId: RelationshipId): Unit = db.delete(BaseSerializer.encodeLong(relId))

  def getTypeId(relId: RelationshipId): Option[TypeId] = {
    val value = db.get(BaseSerializer.encodeLong(relId))
    if(value != null) Some(BaseSerializer.decodeInt(value))
    else None
  }
}

