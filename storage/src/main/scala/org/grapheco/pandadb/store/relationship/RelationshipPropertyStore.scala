package org.grapheco.pandadb.store.relationship

import org.grapheco.pandadb.serializer.{BaseSerializer, NodeSerializer, RelationshipSerializer}
import org.grapheco.pandadb.store.meta.TypeManager.{NodeId, PropertyId, RelationshipId, TypeId}
import org.grapheco.pandadb.store.storage.{KeyValueDBTransaction, RocksDBStorageTX}
import org.grapheco.pandadb.serializer.SpecialID._
import org.grapheco.pandadb.store.transaction.{InternalTransaction, InternalTransactionalStore, TransactionConfig}
import org.grapheco.pandadb.util.LoanPattern
import org.rocksdb.WriteBatch

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 7:44 下午 2022/2/2
 * @Modified By:
 */
class RelationshipPropertyStore(rocksDB: RocksDBStorageTX) extends InternalTransactionalStore {

  override def beginTransaction(transactionConfig: TransactionConfig): RelationshipPropertyTransaction = {
    val db = rocksDB.beginTransaction(transactionConfig)
    val relationshipPropertyTX: RelationshipPropertyTX = new RelationshipPropertyTX(rocksDB, db)
    RelationshipPropertyTransaction(db, relationshipPropertyTX)
  }

  override def close(): Unit = rocksDB.close()
}

case class RelationshipPropertyTransaction(db: KeyValueDBTransaction, relationshipPropertyTX:RelationshipPropertyTX
                                           ) extends  InternalTransaction {

  override def commit(): Unit = db.commit()

  override def rollback(): Unit = db.rollback()

  override def close(): Unit = db.close()
}

class RelationshipPropertyTX(rocksDB: RocksDBStorageTX, db: KeyValueDBTransaction){

  def set(relationshipId: Long, fromId: Long, toId: Long, typeId: Int, props: Map[Int, Any]): Unit = {
    val shardKey = NodeSerializer.encodeShardKeyByLabel(typeId)
    val relationKeyValue = RelationshipSerializer.encodeDirectedRelationshipKey(fromId, typeId, toId)
    db.put(RelationshipSerializer.encodeRelationshipPropKey(relationshipId, REL_LABEL_ID), relationKeyValue, shardKey)
    props.foreach(kv=>db.put(RelationshipSerializer.encodeRelationshipPropKey(relationshipId, kv._1), BaseSerializer.encodeAny(kv._2), shardKey))
  }
  def set(relationship: StoredRelationship): Unit = {
    val relId = relationship.id
    val shardKey = NodeSerializer.encodeShardKeyByLabel(relationship.typeId)
    val relationKeyValue = RelationshipSerializer.encodeDirectedRelationshipKey(relationship.from, relationship.typeId, relationship.to)
    db.put(RelationshipSerializer.encodeRelationshipPropKey(relId, REL_LABEL_ID), relationKeyValue, shardKey)
    relationship.props.foreach(kv => db.put(RelationshipSerializer.encodeRelationshipPropKey(relId, kv._1), kv._2, shardKey))
  }

  def set(relationshipId: RelationshipId, typeId: TypeId, propId: PropertyId, value: Any): Unit =
    db.put(RelationshipSerializer.encodeRelationshipPropKey(relationshipId, propId), BaseSerializer.encodeAny(value), NodeSerializer.encodeShardKeyByLabel(typeId))

  def delete(relationshipId: RelationshipId): Unit =
    rocksDB.getShards()
      .map(NodeSerializer.decodeShardKey2LabelId(_))
      .foreach(shardKey=>delete(relationshipId, shardKey))

  def delete(relationshipId: RelationshipId, propertyId: PropertyId, typeId: TypeId): Unit =
    db.delete(RelationshipSerializer.encodeRelationshipPropKey(relationshipId,propertyId),NodeSerializer.encodeShardKeyByLabel(typeId))

  def delete(relationshipId: RelationshipId, typeId: TypeId): Unit = {//TODO update StatisticsStoreAPI._relPropCountById ...
    val startId = RelationshipSerializer.encodeRelationshipPropKey(relationshipId, 0)
    val endId = RelationshipSerializer.encodeRelationshipPropKey(relationshipId, Int.MaxValue)
    db.deleteRange(startId, endId, NodeSerializer.encodeShardKeyByLabel(typeId))
  }

  def set(relationships: Seq[StoredRelationship]): Unit = {
    val writeBatch = new WriteBatch()
    val typeIdSet: scala.collection.mutable.Set[Int] = scala.collection.mutable.Set.empty[Int]
    var index = 0

    relationships.foreach(relationship => {
      typeIdSet.add(relationship.typeId)
      val relId = relationship.id
      val shardKey = NodeSerializer.encodeShardKeyByLabel(relationship.typeId)
      val cf = rocksDB.getCFHandler(shardKey)
      val relationKeyValue = RelationshipSerializer.encodeDirectedRelationshipKey(relationship.from, relationship.typeId, relationship.to)
      writeBatch.put(cf, RelationshipSerializer.encodeRelationshipPropKey(relId, REL_LABEL_ID), relationKeyValue)
      relationship.props.foreach(kv => writeBatch.put(cf, RelationshipSerializer.encodeRelationshipPropKey(relId, kv._1), kv._2))
      index += 1
      //      TODO Batch size can be configured
      if(index == 800){
        db.write(writeBatch)
        writeBatch.clear()
        index = 0
      }
    })
    if(index > 0){
      db.write(writeBatch)
    }
    writeBatch.close()
    typeIdSet.foreach(typeId => rocksDB.compactRange(null, null, NodeSerializer.encodeShardKeyByLabel(typeId)))
  }

  def delete(idTypes: Seq[(RelationshipId, TypeId)]): Unit = {
    val writeBatch = new WriteBatch()
    val typeIdSet: scala.collection.mutable.Set[Int] = scala.collection.mutable.Set.empty[Int]
    var index = 0

    idTypes.foreach(idType => {
      typeIdSet.add(idType._2)
      val cfArray = NodeSerializer.encodeShardKeyByLabel(idType._2)

      LoanPattern.withResource(db.newIterator(cfArray)){
        iter => {
          val prefix = BaseSerializer.encodeLong(idType._1)
          iter.seek(prefix)
          while (iter.isValid && iter.key().startsWith(prefix)){
            writeBatch.delete(rocksDB.getCFHandler(cfArray), iter.key())
            index += 1
            iter.next()
          }
        }
      }
//      TODO Batch size can be configured
      if(index == 800){
        db.write(writeBatch)
        writeBatch.clear()
        index = 0
      }
    })
    if(index > 0){
      db.write(writeBatch)
    }
    writeBatch.close()
    typeIdSet.foreach(typeId => rocksDB.compactRange(null, null, NodeSerializer.encodeShardKeyByLabel(typeId)))
  }

  def deleteRelationsByTypeId(typeId: TypeId): Unit = db.deleteByShard(NodeSerializer.encodeShardKeyByLabel(typeId))

  def deleteProperties(relationshipId: RelationshipId, typeId: TypeId): Unit = {
    val startId = RelationshipSerializer.encodeRelationshipPropKey(relationshipId, 1)
    val endId = RelationshipSerializer.encodeRelationshipPropKey(relationshipId, Int.MaxValue)
    db.deleteRange(startId, endId, NodeSerializer.encodeShardKeyByLabel(typeId))
  }


  def get(relationshipId: RelationshipId): Option[StoredRelationship] = {
    rocksDB.getShards()
      .map(NodeSerializer.decodeShardKey2LabelId(_))
      .foreach(shardKey=>{
      val relStore = get(relationshipId, shardKey)
      if(relStore.nonEmpty) return relStore
    })
    None
  }
  def get(relationshipId: RelationshipId, typeId: TypeId): Option[StoredRelationship] = {
    val keyPrefix = BaseSerializer.encodeLong(relationshipId)
    LoanPattern.withResource( db.newIterator(NodeSerializer.encodeShardKeyByLabel(typeId))){
      iter => {
        iter.seek(keyPrefix)
        if(iter.isValid && iter.key().startsWith(keyPrefix)){
          val relIdValue = RelationshipSerializer.decodeRelationshipDirectionKey(iter.value())
          val fromId = relIdValue._1
          val toId = relIdValue._3
          iter.next()
          val props = scala.collection.mutable.Map[Int, Array[Byte]]()
          while (iter.isValid && iter.key().startsWith(keyPrefix)){
            props.put(RelationshipSerializer.decodeRelationshipPropKey(iter.key())._2, iter.value())
            iter.next()
          }
          Some(StoredRelationship(relationshipId,fromId,toId,typeId = typeId, props = props.toMap))
        }else None
      }
    }
  }

  def getRelationWithoutProperty(relationshipId: RelationshipId, typeId: TypeId): Option[(NodeId, NodeId)] = {
    LoanPattern.withResource(db.newIterator(NodeSerializer.encodeShardKeyByLabel(typeId))){
      iter => {
        val keyPrefix = BaseSerializer.encodeLong(relationshipId)
        iter.seek(keyPrefix)
        if(iter.isValid && iter.key().startsWith(keyPrefix)){
          val relIdValue = RelationshipSerializer.decodeRelationshipDirectionKey(iter.value())
          val fromId = relIdValue._1
          val toId = relIdValue._3
          Some((fromId,toId))
        }else None
      }
    }
  }

  def exist(relationshipId: RelationshipId): Boolean = rocksDB.getShards()
    .map(NodeSerializer.decodeShardKey2LabelId(_))
    .forall(shardKey=>exist(relationshipId, shardKey))

  def exist(relationshipId: RelationshipId, typeId: TypeId): Boolean =
    db.get(RelationshipSerializer.encodeRelationshipPropKey(relationshipId, REL_LABEL_ID), NodeSerializer.encodeShardKeyByLabel(typeId)) != null

  def all(): Iterator[StoredRelationship] = {
    rocksDB.getShards().map(NodeSerializer.decodeShardKey2LabelId(_))
      .map(shardKey=>getByTypeId(shardKey)).iterator.flatten
  }

  def getRelIdByTypeId(typeId: TypeId): Iterator[RelationshipId] = {
    val iter = db.newIterator(NodeSerializer.encodeShardKeyByLabel(typeId), keepAlive = true)
    iter.seekToFirst()
    new Iterator[RelationshipId] {
      override def hasNext: Boolean = {
        val boolean = iter.isValid
        if(!boolean) iter.close()
        boolean
      }

      override def next(): RelationshipId = {
        val relationshipId = RelationshipSerializer.decodeRelationshipPropKey(iter.key())._1
        iter.next()
        while (iter.isValid && RelationshipSerializer.decodeRelationshipPropKey(iter.key())._2 != REL_LABEL_ID) {
          iter.next()
        }
        relationshipId
      }
    }
  }

  def getByTypeId(typeId: TypeId): Iterator[StoredRelationship] ={
    val iter = db.newIterator(NodeSerializer.encodeShardKeyByLabel(typeId), keepAlive = true)
    iter.seekToFirst()
    new Iterator[StoredRelationship] {
      override def hasNext: Boolean = {
        val boolean = iter.isValid
        if(!boolean) iter.close()
        boolean
      }
      override def next(): StoredRelationship = {
        val relationshipId = RelationshipSerializer.decodeRelationshipPropKey(iter.key())._1
        val relIdValue = RelationshipSerializer.decodeRelationshipDirectionKey(iter.value())
        val fromId = relIdValue._1
        val toId = relIdValue._3
        val props = scala.collection.mutable.Map[Int, Array[Byte]]()
        iter.next()
        while (iter.isValid && RelationshipSerializer.decodeRelationshipPropKey(iter.key())._1==relationshipId){
          props.put(RelationshipSerializer.decodeRelationshipPropKey(iter.key())._2, iter.value())
          iter.next()
        }
        StoredRelationship(relationshipId,fromId,toId,typeId = typeId, props = props.toMap)
      }
    }
  }

  def count: Long = all.length
}
