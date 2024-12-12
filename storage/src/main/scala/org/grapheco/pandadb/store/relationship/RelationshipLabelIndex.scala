package org.grapheco.pandadb.store.relationship

import org.grapheco.pandadb.serializer.BaseSerializer
import org.grapheco.pandadb.store.meta.IdGenerator
import org.grapheco.pandadb.store.meta.TypeManager._
import org.grapheco.pandadb.store.storage.{KeyValueDBTransaction, RocksDBStorageTX}
import org.grapheco.pandadb.store.transaction.{InternalTransaction, InternalTransactionalStore, TransactionConfig}
import org.rocksdb.WriteBatch

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 12:42 下午 2022/2/4
 * @Modified By:
 */
class RelationshipLabelIndex(rocksDB: RocksDBStorageTX) extends InternalTransactionalStore {
  def beginTransaction(transactionConfig: TransactionConfig): RelationshipLabelStoreTX = {
    val relLabelDb = rocksDB.beginTransaction(transactionConfig)
    RelationshipLabelStoreTX(relLabelDb, new RelationshipLabelIndexTX(rocksDB, relLabelDb), new IdGenerator(relLabelDb, 200))
  }
  def close(): Unit = rocksDB.close()
}

case class  RelationshipLabelStoreTX(relLabelDb: KeyValueDBTransaction,relationshipLabelIndexTX:RelationshipLabelIndexTX
                                     , relationIdGenerator: IdGenerator) extends InternalTransaction{

  override def commit(): Unit = relLabelDb.commit()

  override def rollback(): Unit = relLabelDb.rollback()

  override def close(): Unit = relLabelDb.close()
}

class RelationshipLabelIndexTX(rocksDB: RocksDBStorageTX, db:KeyValueDBTransaction){
  def set(labelId: TypeId, relId: RelationshipId): Unit = db.put(BaseSerializer.encodeLong(relId), BaseSerializer.encodeInt(labelId))

  def set(ids: Seq[(TypeId, RelationshipId)]): Unit = {
    var index = 0
    val writeBatch = new WriteBatch()
    ids.foreach(id => {
      writeBatch.put(BaseSerializer.encodeLong(id._2), BaseSerializer.encodeInt(id._1))
      index += 1
      //      TODO Batch size can be configured
      if(index == 800){
        db.write(writeBatch)
        writeBatch.clear()
        index = 0
      }
    })
    if(index > 0) db.write(writeBatch)
    writeBatch.close()
    rocksDB.compactRange(null, null)
  }

  def delete(relId: RelationshipId): Unit = db.delete(BaseSerializer.encodeLong(relId))

  def delete(relIds: Seq[RelationshipId]): Unit = {
    var index = 0
    val writeBatch = new WriteBatch()
    relIds.foreach(relId => {
      writeBatch.delete(BaseSerializer.encodeLong(relId))
      index += 1
//      TODO Batch size can be configured
      if(index == 800){
        db.write(writeBatch)
        writeBatch.clear()
        index = 0
      }
    })
    if(index > 0) db.write(writeBatch)
    writeBatch.close()
    rocksDB.compactRange(null, null)
  }

  def getTypeId(relId: RelationshipId): Option[TypeId] = {
    val value = db.get(BaseSerializer.encodeLong(relId))
    if(value != null) Some(BaseSerializer.decodeInt(value))
    else None
  }
}

