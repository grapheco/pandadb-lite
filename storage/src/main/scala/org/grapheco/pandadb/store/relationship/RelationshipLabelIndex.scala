package org.grapheco.pandadb.store.relationship

import org.grapheco.pandadb.serializer.BaseSerializer
import org.grapheco.pandadb.store.meta.TypeManager._
import org.grapheco.pandadb.store.storage.{RocksDBStorageTX, KeyValueDBTransaction}
import org.grapheco.pandadb.store.transaction.{InternalTransaction, InternalTransactionalStore}

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 12:42 下午 2022/2/4
 * @Modified By:
 */
class RelationshipLabelIndex(rocksDB: RocksDBStorageTX) extends InternalTransactionalStore {
  def beginTransaction(): RelationshipLabelIndexTX = new RelationshipLabelIndexTX(rocksDB.beginTransaction())
  def close(): Unit = rocksDB.close()
}

class RelationshipLabelIndexTX(db:KeyValueDBTransaction) extends InternalTransaction{

  override def commit(): Unit = db.commit()

  override def rollback(): Unit = db.rollback()

  override def close(): Unit = db.close()

  def set(labelId: TypeId, relId: RelationshipId): Unit = db.put(BaseSerializer.encodeLong(relId), BaseSerializer.encodeInt(labelId))

  def delete(relId: RelationshipId): Unit = db.delete(BaseSerializer.encodeLong(relId))

  def getTypeId(relId: RelationshipId): Option[TypeId] = {
    val value = db.get(BaseSerializer.encodeLong(relId))
    if(value != null) Some(BaseSerializer.decodeInt(value))
    else None
  }
}

