package org.grapheco.pandadb.store.node

import io.netty.buffer.PooledByteBufAllocator
import org.grapheco.pandadb.serializer.SpecialID.{NONE_LABEL_ID, PROP_LABEL_ID}
import org.grapheco.pandadb.serializer.{BaseSerializer, NodeSerializer}
import org.grapheco.pandadb.store.meta.TypeManager._
import org.grapheco.pandadb.store.storage.{KeyValueDB, KeyValueDBTransaction, RocksDBStorage, RocksDBStorageTX}
import org.grapheco.pandadb.store.transaction.{InternalTransaction, InternalTransactionalStore, TransactionConfig}
import org.grapheco.pandadb.util.LoanPattern
import org.rocksdb.WriteBatch

import scala.collection.mutable.ArrayBuffer

/**
 * @Author: RenHao
 * @Description:
 * @Date: Created at 4/17/24 1:37 PM
 * @Modified By:
 */

class NodeStore(rocksDB: RocksDBStorageTX) extends InternalTransactionalStore{
  def beginTransaction(transactionConfig: TransactionConfig): NodeStoreTransaction =
    new NodeStoreTransaction(rocksDB, rocksDB.beginTransaction(transactionConfig))

  def close(): Unit = rocksDB.close()
}

class NodeStoreTransaction(rocksDB: RocksDBStorageTX, db:KeyValueDBTransaction) extends InternalTransaction{
  // The allocator is used to allocate ByteBuf for high performance Serializing.
  val allocator: PooledByteBufAllocator = PooledByteBufAllocator.DEFAULT

  override def commit(): Unit = db.commit()
  override def rollback(): Unit = db.rollback()
  override def close(): Unit = db.close()

  def write(batch: WriteBatch): Unit = {
    db.write(batch)
  }

  // [labelId,nodeId]->[Node]
  def set(nodeId: NodeId, labelIds: Array[LabelId], props: Map[Int, Array[Byte]]): Unit = {
    if (labelIds.nonEmpty) {
      labelIds.foreach(labelId => {
        val shardKey = NodeSerializer.encodeShardKeyByLabel(labelId)
        db.put(NodeSerializer.encodeNodeKey(nodeId, PROP_LABEL_ID), BaseSerializer.encodeAny(labelIds), shardKey)
        props.foreach(kv => db.put(NodeSerializer.encodeNodeKey(nodeId, kv._1), kv._2, shardKey))

      })
    } else {
      val shardKey = NodeSerializer.encodeShardKeyByLabel(NONE_LABEL_ID)
      db.put(NodeSerializer.encodeNodeKey(nodeId, PROP_LABEL_ID), BaseSerializer.encodeAny(Array(NONE_LABEL_ID)), shardKey)
      props.foreach(kv=>db.put(NodeSerializer.encodeNodeKey(nodeId,kv._1),kv._2,shardKey))
    }
  }

  def set(labelId: LabelId, node: StoredNodeWithProperty): Unit = {
    if(!node.labelIds.contains(labelId)){
      val shardKey = NodeSerializer.encodeShardKeyByLabel(labelId)
      if(labelId!=NONE_LABEL_ID){
        val arrayBuffer: ArrayBuffer[LabelId] = ArrayBuffer[LabelId]() ++= node.labelIds
        arrayBuffer.append(labelId)
        db.put(NodeSerializer.encodeNodeKey(node.id, PROP_LABEL_ID), BaseSerializer.encodeAny(arrayBuffer.toArray), shardKey)
        node.props.foreach(kv => db.put(NodeSerializer.encodeNodeKey(node.id, kv._1), kv._2, shardKey))
        node.labelIds.foreach(lid => {
          val shardKey = NodeSerializer.encodeShardKeyByLabel(lid)
          db.put(NodeSerializer.encodeNodeKey(node.id, PROP_LABEL_ID), BaseSerializer.encodeAny(arrayBuffer.toArray), shardKey)
        })
      }else{
        db.put(NodeSerializer.encodeNodeKey(node.id, PROP_LABEL_ID), BaseSerializer.encodeAny(Array(PROP_LABEL_ID)), shardKey)
        node.props.foreach(kv => db.put(NodeSerializer.encodeNodeKey(node.id, kv._1), kv._2, shardKey))
      }

    }
  }

  def set(node: StoredNodeWithProperty): Unit =
    set(node.id, node.labelIds, node.props)

  def getNodeKeysById(nodeId: NodeId, labelId: LabelId): Array[Int] = {
    val shardKey = NodeSerializer.encodeShardKeyByLabel(labelId)
    val prefix = BaseSerializer.encodeLong(nodeId)
    LoanPattern.withResource(db.newIterator(shardKey)){
      iter => {
        iter.seek(prefix)
        val keys = new ArrayBuffer[Int]()
        while(iter.isValid && iter.key().startsWith(prefix)){
          val propId = NodeSerializer.decodeNodeKey(iter.key())._2
          if(propId != PROP_LABEL_ID){
            keys.append(propId)
          }
          iter.next()
        }
        keys.toArray
      }
    }
  }

  def  getNodePropValueByKId(nodeId: NodeId, labelId: LabelId, propKeyId: Int): Any = {
    val value = db.get(NodeSerializer.encodeNodeKey(nodeId, propKeyId), NodeSerializer.encodeShardKeyByLabel(labelId))
    if(value == null) null else BaseSerializer.decodeAny(value)
  }

  def get(nodeId: NodeId, labelId: LabelId): Option[StoredNodeWithProperty] = {
    val shardKey = NodeSerializer.encodeShardKeyByLabel(labelId)
    val prefix = BaseSerializer.encodeLong(nodeId)
    LoanPattern.withResource(db.newIterator(shardKey)){
      iter => {
        iter.seek(prefix)
        val props = scala.collection.mutable.Map.empty[PropertyId, Array[Byte]]
        var labels: Array[LabelId] = Array.empty
        if(!iter.isValid) return None
        while(iter.isValid && iter.key().startsWith(prefix)){
          val propId = NodeSerializer.decodeNodeKey(iter.key())._2
          if(propId == PROP_LABEL_ID){
            labels = BaseSerializer.decodeAny(iter.value()).asInstanceOf[Array[LabelId]]
          }else{
            props.put(propId, iter.value())
          }
          iter.next()
        }
        Some(StoredNodeWithProperty(nodeId, labels, props.toMap))
      }
    }
  }

  def all(): Iterator[StoredNodeWithProperty] = {
    val shards = rocksDB.getShards()
    val shardNames = shards.map(NodeSerializer.decodeShardKey2LabelId(_))
    shardNames.map(getNodesByLabel(_, true)).iterator.flatten
  }

  def getPropsByLabel(labelId: LabelId, propId: PropertyId): Iterator[(Array[Byte], NodeId)] ={
    val shardKey = NodeSerializer.encodeShardKeyByLabel(labelId)
    val iter = db.newIterator(shardKey, keepAlive = true)
    iter.seekToFirst()
    new Iterator[(Array[Byte], NodeId)]() {
      override def hasNext: Boolean = {
        val boolean: Boolean = iter.isValid
        if(!boolean) iter.close()
        boolean
      }

      override def next(): (Array[Byte], NodeId) = {
        val key = NodeSerializer.decodeNodeKey(iter.key())
        val result = if (key._2 != propId) (Array.emptyByteArray, -1L)
        else (iter.value(), key._1)
        iter.next()
        result
      }
    }.filter(_._2 != -1L)
  }

  def getNodesByLabel(labelId: LabelId, isfilter:Boolean = false): Iterator[StoredNodeWithProperty] = {
    val shardKey = NodeSerializer.encodeShardKeyByLabel(labelId)
    val iter = db.newIterator(shardKey, keepAlive = true)
    iter.seekToFirst()
    new Iterator[StoredNodeWithProperty]() {
      override def hasNext: Boolean = {
        val boolean: Boolean = iter.isValid
        if(!boolean) iter.close()
        boolean
      }

      override def next(): StoredNodeWithProperty = {
        val key = NodeSerializer.decodeNodeKey(iter.key())
        val value = iter.value()
        val props = scala.collection.mutable.Map.empty[PropertyId, Array[Byte]]
        var labels: Array[LabelId] = Array.empty
        if(key._2==PROP_LABEL_ID){
          labels = BaseSerializer.decodeAny(value).asInstanceOf[Array[LabelId]]
        }else{
          props.put(key._2, value)
        }
        iter.next()
        if(iter.isValid){
          var nextKey = NodeSerializer.decodeNodeKey(iter.key())
          while (iter.isValid && nextKey._1 == key._1){
            if (nextKey._2 == PROP_LABEL_ID) {
              labels = BaseSerializer.decodeAny(iter.value()).asInstanceOf[Array[LabelId]]
            } else {
              props.put(nextKey._2, iter.value())
            }
            iter.next()
            if(iter.isValid){
              nextKey = NodeSerializer.decodeNodeKey(iter.key())
            }
          }
        }
        val node = StoredNodeWithProperty(key._1,labels,props.toMap)
        if(isfilter){
          if(labels.length>1 && labelId!=labels(0)) null else node
        }else node
      }
    }.filter(_!=null)
  }

  def getNodeIdsByLabel(labelId: LabelId): Iterator[NodeId] = {
    val shardKey = NodeSerializer.encodeShardKeyByLabel(labelId)
    val iter = db.newIterator(shardKey, keepAlive = true)
    iter.seekToFirst()

    new Iterator[NodeId]() {
      override def hasNext: Boolean = {
        val boolean: Boolean = iter.isValid
        if(!boolean) iter.close()
        boolean
      }
      var preId: NodeId = -1L
      override def next(): NodeId = {
        val id = NodeSerializer.decodeNodeKey(iter.key())._1
        iter.next()
        if(id == preId) -1L else {
          preId = id
          id
        }
      }
    }.filter(_!= -1L)
  }

  def deleteByPropertyId(nodeId: NodeId, labelIds: Seq[LabelId],propertyId: PropertyId): Unit ={//TODO update StatisticsStoreAPI._nodePropCountById
    val key = NodeSerializer.encodeNodeKey(nodeId, propertyId)
    labelIds.foreach(labelId => db.delete(key, NodeSerializer.encodeShardKeyByLabel(labelId)))
  }

  def deleteByLabel(labelId: LabelId): Unit = db.deleteByShard(NodeSerializer.encodeShardKeyByLabel(labelId))

  def delete(nodeId: NodeId, labelId: LabelId): Unit = db.deleteRange(NodeSerializer.encodeNodeKey(nodeId,0) //TODO update StatisticsStoreAPI._nodePropCountById
  ,NodeSerializer.encodeNodeKey(nodeId,Int.MaxValue),NodeSerializer.encodeShardKeyByLabel(labelId))

  def deleteProperties(nodeId: NodeId, labelId: LabelId): Unit = db.deleteRange(NodeSerializer.encodeNodeKey(nodeId,1) //TODO update StatisticsStoreAPI._nodePropCountById
    ,NodeSerializer.encodeNodeKey(nodeId,Int.MaxValue),NodeSerializer.encodeShardKeyByLabel(labelId))

  def updateLabels(nodeId: NodeId, labelIds: Array[LabelId]): Unit ={
    labelIds.foreach(labelId => db.put(NodeSerializer.encodeNodeKey(nodeId,PROP_LABEL_ID), BaseSerializer.encodeAny(labelIds)
      ,NodeSerializer.encodeShardKeyByLabel(labelId)))
  }

  def delete(nodeId: Long, labelIds: Array[LabelId]): Unit = labelIds.foreach(delete(nodeId, _))

  def delete(node: StoredNodeWithProperty): Unit = delete(node.id, node.labelIds)
}
