package org.grapheco.pandadb.store.relationship

import org.grapheco.pandadb.serializer.{BaseSerializer, NodeSerializer, RelationshipSerializer}
import org.grapheco.pandadb.store.meta.TypeManager._
import org.grapheco.pandadb.store.relationship.RelationDirection.{Direction, IN}
import org.grapheco.pandadb.store.storage.{KeyValueDB, KeyValueDBTransaction, RocksDBStorageTX}
import org.grapheco.pandadb.store.transaction.{InternalTransaction, InternalTransactionalStore, TransactionConfig}
import org.rocksdb.WriteBatch

import scala.collection.parallel._

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 8:22 下午 2022/2/2
 * @Modified By:
 */
object RelationDirection extends Enumeration {
  type Direction = Value
  val IN = Value (0)
  val OUT = Value (1)
}

class RelationshipDirectionStore(rocksDB: RocksDBStorageTX, DIRECTION: Direction) extends InternalTransactionalStore {
  def beginTransaction(transactionConfig: TransactionConfig): RelationshipDirectionTX = {
    new RelationshipDirectionTX(rocksDB, rocksDB.beginTransaction(transactionConfig), DIRECTION)
  }
  def close(): Unit = rocksDB.close()
}

class RelationshipDirectionTX(rocksDB: RocksDBStorageTX,db: KeyValueDBTransaction, DIRECTION: Direction)
extends InternalTransaction{
  override def commit(): Unit = db.commit()

  override def rollback(): Unit = db.rollback()

  override def close(): Unit = db.close()

  /**
   * in edge data structure
   * ------------------------
   * type(1Byte),nodeId(8Bytes),relationLabel(4Bytes),category(8Bytes),fromNodeId(8Bytes)-->relationValue(id, properties)
   * ------------------------
   */

  def getKey(relation: StoredRelationship): Array[Byte] =
    if (DIRECTION == IN) RelationshipSerializer.encodeDirectedRelationshipKey(relation.to, relation.typeId, relation.from)
    else                 RelationshipSerializer.encodeDirectedRelationshipKey(relation.from, relation.typeId, relation.to)

  def set(relation: StoredRelationship): Unit = {
    val keyBytes = getKey(relation)
    db.put(keyBytes, BaseSerializer.encodeLong(relation.id),NodeSerializer.encodeShardKeyByLabel(relation.typeId))
  }

  def delete(relation: StoredRelationship): Unit = {
    val keyBytes = getKey(relation)
    db.delete(keyBytes,NodeSerializer.encodeShardKeyByLabel(relation.typeId))
  }

  def delete(fromId: NodeId, typeId: TypeId, toId: NodeId): Unit = {
    val shardKey = NodeSerializer.encodeShardKeyByLabel(typeId)
    if (DIRECTION == IN) db.delete(RelationshipSerializer.encodeDirectedRelationshipKey(toId, typeId, fromId),shardKey)
    else db.delete(RelationshipSerializer.encodeDirectedRelationshipKey(fromId, typeId, toId),shardKey)
  }

  def set(ids: Seq[(NodeId, TypeId, NodeId, RelationshipId)]): Unit = {
    val typeIdSet: scala.collection.mutable.Set[Int] = scala.collection.mutable.Set.empty[Int]
    val writeBatch = new WriteBatch()
    var index = 0
    ids.foreach(id => {
      typeIdSet.add(id._2)
      val shardKey = rocksDB.getCFHandler(NodeSerializer.encodeShardKeyByLabel(id._2))
      if (DIRECTION == IN) writeBatch.put(shardKey, RelationshipSerializer.encodeDirectedRelationshipKey(id._3, id._2, id._1), BaseSerializer.encodeLong(id._4))
      else writeBatch.put(shardKey, RelationshipSerializer.encodeDirectedRelationshipKey(id._1, id._2, id._3), BaseSerializer.encodeLong(id._4))
      index += 1
      //TODO Batch size can be configured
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

  def delete(ids: Seq[(NodeId, TypeId, NodeId)]): Unit = {
    val typeIdSet: scala.collection.mutable.Set[Int] = scala.collection.mutable.Set.empty[Int]
    val writeBatch = new WriteBatch()
    var index = 0
    ids.foreach(id => {
      typeIdSet.add(id._2)
      val shardKey = rocksDB.getCFHandler(NodeSerializer.encodeShardKeyByLabel(id._2))
      if (DIRECTION == IN) writeBatch.delete(shardKey, RelationshipSerializer.encodeDirectedRelationshipKey(id._3, id._2, id._1))
      else writeBatch.delete(shardKey, RelationshipSerializer.encodeDirectedRelationshipKey(id._1, id._2, id._3))
      index += 1
      //TODO Batch size can be configured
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

  def deleteRange(firstId: Long): Unit = {
    rocksDB.getShards().foreach(shardKey=>{
      db.deleteRange(
        RelationshipSerializer.encodeRelationshipPrefix(firstId, 0),
        RelationshipSerializer.encodeRelationshipPrefix(firstId, Int.MaxValue),shardKey)

    })
  }

  def deleteRange(firstId: Long, typeId: Int): Unit = {
    db.deleteRange(
      RelationshipSerializer.encodeDirectedRelationshipKey(firstId, typeId, 0),
      RelationshipSerializer.encodeDirectedRelationshipKey(firstId, typeId, Long.MaxValue),NodeSerializer.encodeShardKeyByLabel(typeId))

  }

  def get(node1: Long, edgeType: Int, node2: Long): Option[Long] = {
    val keyBytes = RelationshipSerializer.encodeDirectedRelationshipKey(node1, edgeType, node2)
    val value = db.get(keyBytes, NodeSerializer.encodeShardKeyByLabel(edgeType))
    if (value!=null)
      Some(BaseSerializer.decodeLong(value))
    else
      None
  }

  def getNodeIds(nodeId: Long): Iterator[Long] = {
    val prefix = RelationshipSerializer.encodeRelationshipPrefix(nodeId)
    rocksDB.getShards().map(shardKey=>new NodeIdIterator(db, prefix, shardKey))
      .map(_.asInstanceOf[Iterator[Long]])
      .reduceOption(_ ++ _).getOrElse(Iterator.empty)
  }

  def getNodeIds(nodeId: Long, edgeType: Int): Iterator[Long] = {
    val prefix = RelationshipSerializer.encodeRelationshipPrefix(nodeId, edgeType)
    new NodeIdIterator(db, prefix, NodeSerializer.encodeShardKeyByLabel(edgeType))
  }

  class NodeIdIterator(db: KeyValueDBTransaction, prefix: Array[Byte], shardKey: Array[Byte]) extends Iterator[Long]{
    val iter = db.newIterator(shardKey, keepAlive = true)
    iter.seek(prefix)
    override def hasNext: Boolean = {
      val boolean = iter.isValid && iter.key().startsWith(prefix)
      if(!boolean) iter.close()
      boolean
    }

    override def next(): Long = {
      val fromNodeId = BaseSerializer.decodeLong(iter.key(), 12)
      iter.next()
      fromNodeId
    }
  }

  def getRelationIds(nodeId: Long): Iterator[Long] = {
    val prefix = RelationshipSerializer.encodeRelationshipPrefix(nodeId)
    rocksDB.getShards().map(new RelationIdIterator(db, prefix, _))
      .map(_.asInstanceOf[Iterator[Long]])
      .reduceOption(_ ++ _).getOrElse(Iterator.empty)
  }

  def getRelationIds(nodeId: Long, edgeType: Int): Iterator[Long] = {
    val prefix = RelationshipSerializer.encodeRelationshipPrefix(nodeId, edgeType)
    new RelationIdIterator(db, prefix, NodeSerializer.encodeShardKeyByLabel(edgeType))
  }

  class RelationIdIterator(db: KeyValueDBTransaction, prefix: Array[Byte], shardKey: Array[Byte]) extends Iterator[Long]{
    val iter = db.newIterator(shardKey, keepAlive = true)
    iter.seek(prefix)

    override def hasNext: Boolean = {
      val boolean = iter.isValid && iter.key().startsWith(prefix)
      if(!boolean) iter.close()
      boolean
    }

    override def next(): Long = {
      val id = BaseSerializer.decodeLong(iter.value())
      iter.next()
      id
    }
  }

  def getRelations(nodeIds: Long*): Iterator[StoredRelationship] = {
    val prefixes = nodeIds.map(RelationshipSerializer.encodeRelationshipPrefix(_))
    multiPrefixQueryParallel(prefixes, rocksDB.getShards())
  }

  def getRelations(nodeId: Long, edgeType: Int): Iterator[StoredRelationship] = {
    val prefix = RelationshipSerializer.encodeRelationshipPrefix(nodeId, edgeType)
    new RelationshipIterator(db, prefix, NodeSerializer.encodeShardKeyByLabel(edgeType))
  }

  def getRelation(firstNodeId: Long, edgeType: Int, secondNodeId: Long): Option[StoredRelationship] = {
    val key = RelationshipSerializer.encodeDirectedRelationshipKey(firstNodeId, edgeType, secondNodeId)
    val values = db.get(key, NodeSerializer.encodeShardKeyByLabel(edgeType))
    if (values == null) None
    else {
      val id = BaseSerializer.decodeLong(values)
      if(DIRECTION==IN) Option(StoredRelationship(id, secondNodeId, firstNodeId, edgeType))
      else              Option(StoredRelationship(id, firstNodeId, secondNodeId, edgeType))
    }
  }

  def getRelationsWithType(keys: Seq[(Long, Int)]): Iterator[StoredRelationship] ={
    val prefixes = keys.map(key=>RelationshipSerializer.encodeRelationshipPrefix(key._1, key._2))
    multiPrefixQueryParallel(prefixes, rocksDB.getShards())
  }
  def getRelationBetween(keys: Seq[(Long, Int, Long)]): Iterator[Option[StoredRelationship]] ={
    val keysSerializer = keys.map(key=>(key, RelationshipSerializer.encodeDirectedRelationshipKey(key._1, key._2, key._3)))
    keysSerializer.toParArray.map(kv=>(kv._1,db.get(kv._2, NodeSerializer.encodeShardKeyByLabel(kv._1._2)))).map(value=>{
      if(value._2 == null) None
      else{
        val id = BaseSerializer.decodeLong(value._2)
        if (DIRECTION == IN) Option(StoredRelationship(id, value._1._3, value._1._1, value._1._2))
        else Option(StoredRelationship(id, value._1._1, value._1._3, value._1._2))
      }
    }).toIterator
  }

  def multiPrefixQueryParallel(prefixes: Seq[Array[Byte]], shardKeys: Array[Array[Byte]]): Iterator[StoredRelationship] ={
    shardKeys.toParArray.flatMap(shardKey=>
      prefixes.toParArray.map(prefix => new RelationshipIterator(db, prefix, shardKey))
        .map(_.asInstanceOf[Iterator[StoredRelationship]])
    ).reduceOption(_ ++ _).getOrElse(Iterator.empty)
  }

  private class RelationshipIterator(db: KeyValueDBTransaction, prefix: Array[Byte], shardKey: Array[Byte]) extends Iterator[StoredRelationship]{
    val iter = db.newIterator(shardKey, keepAlive = true)
    iter.seek(prefix)
    override def hasNext: Boolean = {
      val booblean = iter.isValid && iter.key().startsWith(prefix)
      if(!booblean) iter.close()
      booblean
    }

    override def next(): StoredRelationship = {
      val key = iter.key()
      val decodedKey = RelationshipSerializer.decodeRelationshipDirectionKey(key)
      val node1 = decodedKey._1
      val typeId = decodedKey._2
      val node2 = decodedKey._3
      val relationshipId = BaseSerializer.decodeLong(iter.value())
      val res =
        if(DIRECTION==IN) StoredRelationship(relationshipId, node2, node1, typeId)
        else              StoredRelationship(relationshipId, node1, node2, typeId)
      iter.next()
      res
    }
  }

  def all(): Iterator[StoredRelationship] = {
    //Seek (Array.emptyByteArray) locates the first key value pair in db
    rocksDB.getShards().map(new RelationshipIterator(db, Array.emptyByteArray, _))
      .map(_.asInstanceOf[Iterator[StoredRelationship]])
      .reduceOption(_ ++ _).getOrElse(Iterator.empty)
  }
}
