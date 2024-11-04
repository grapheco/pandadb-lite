package org.grapheco.pandadb.store.node

import org.grapheco.pandadb.serializer.NodeSerializer
import org.grapheco.pandadb.store.meta.IdGenerator
import org.grapheco.pandadb.store.meta.TypeManager.{LabelId, NodeId}
import org.grapheco.pandadb.store.storage.{KeyValueDBTransaction, RocksDBStorageTX}
import org.grapheco.pandadb.store.transaction.{InternalTransaction, InternalTransactionalStore, TransactionConfig}
import org.grapheco.pandadb.util.LoanPattern
import org.rocksdb.WriteBatch

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 10:58 下午 2022/1/31
 * @Modified By:
 */

case class NodeLabelTX(nodeLabelDB: KeyValueDBTransaction, idGenerator: IdGenerator, nodeLabelStoreTransaction: NodeLabelStoreTransaction)
extends InternalTransaction{
  override def commit(): Unit = nodeLabelDB.commit()
  override def rollback(): Unit = nodeLabelDB.rollback()
  override def close(): Unit = nodeLabelDB.close()
}

class NodeLabelStore(rocksDB: RocksDBStorageTX) extends InternalTransactionalStore{
  def beginTransaction(transactionConfig: TransactionConfig): NodeLabelTX  = {
    val nodeLabelDBTX = rocksDB.beginTransaction(transactionConfig)
    NodeLabelTX(nodeLabelDBTX, new IdGenerator(nodeLabelDBTX, 200), new NodeLabelStoreTransaction(nodeLabelDBTX))
  }
  def close(): Unit = rocksDB.close()
}

class NodeLabelStoreTransaction(db: KeyValueDBTransaction)  {
  // [nodeId,labelId]->[null]
  def set(nodeId: NodeId, labelId: LabelId): Unit =
    db.put(NodeSerializer.encodeNodeLabelKey(nodeId, labelId), Array.emptyByteArray)

  def set(nodeId: NodeId, labels: Array[LabelId]): Unit = labels.foreach(set(nodeId, _))

  def delete(nodeId: NodeId, labelId: LabelId): Unit =
    db.delete(NodeSerializer.encodeNodeLabelKey(nodeId, labelId))

  def delete(nodeId: NodeId): Unit =
    db.deleteRange(NodeSerializer.encodeNodeLabelKey(nodeId, 0),
      NodeSerializer.encodeNodeLabelKey(nodeId, Int.MaxValue))

  def get(nodeId: NodeId): Option[LabelId] = {
    var labelId: Option[LabelId] = None
    val keyPrefix = NodeSerializer.encodeNodeLabelKey(nodeId)
    LoanPattern.withResource(db.newIterator()){
      iter => {
        iter.seek(keyPrefix)
        if (iter.isValid && iter.key().startsWith(keyPrefix)) labelId = Some(NodeSerializer.decodeLabelIdInNodeLabelKey(iter.key()))
        labelId
      }
    }
  }

  def exist(nodeId: NodeId, label: LabelId): Boolean = {
    val key = NodeSerializer.encodeNodeLabelKey(nodeId, label)
    db.get(key)!=null
  }

  def getAll(nodeId: NodeId): Array[LabelId] = {
    val keyPrefix = NodeSerializer.encodeNodeLabelKey(nodeId)
    LoanPattern.withResource(db.newIterator()){
      iter =>{
        iter.seek(keyPrefix)
        new Iterator[LabelId] (){
          override def hasNext: Boolean = iter.isValid && iter.key().startsWith(keyPrefix)

          override def next(): LabelId = {
            val label: LabelId = NodeSerializer.decodeLabelIdInNodeLabelKey(iter.key())
            iter.next()
            label
          }
        }.toArray
      }
    }
  }


  def write(batch: WriteBatch): Unit = {
    db.write(batch)
  }

  def getNodesCount: Long = {
    LoanPattern.withResource(db.newIterator()){
      iter => {
        iter.seekToFirst()
        var count:Long = 0
        var currentNode:Long = 0
        while (iter.isValid){
          val id = NodeSerializer.decodeNodeIdInNodeLabelKey(iter.key())
          if (currentNode != id){
            currentNode = id
            count +=1
          }
          iter.next()
        }
        count
      }
    }
  }
}
