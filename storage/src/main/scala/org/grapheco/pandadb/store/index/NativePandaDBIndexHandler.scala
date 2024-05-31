package org.grapheco.pandadb.store.index

import org.grapheco.pandadb.serializer.BaseSerializer
import org.grapheco.pandadb.serializer.KeyConverter.PropertyId
import org.grapheco.pandadb.store.node.StoredNodeWithProperty

class NativePandaDBIndexHandler(indexStoreAPI: IndexTransaction) extends IndexHandler {

  private var pandadbIndex: PandadbIndex = null

  override def getPropId: PropertyId = pandadbIndex.propertyIds.head

  override def indexBatch(nodes: Iterator[(Array[Byte], Long)], forExactlySearch: Boolean): Unit = {
    indexStoreAPI.insertIndexRecordBatch(pandadbIndex.id, nodes)
  }

  override def indexNode(kv: (Array[Byte], Long), forExactlySearch: Boolean): Unit = {
    indexStoreAPI.insertIndexRecord(pandadbIndex.id, kv._1, kv._2)
  }

  override def search(terms: Map[String, Any]): Iterator[Long] = {
    indexStoreAPI.find(pandadbIndex.id, BaseSerializer.encodeAny(terms.head._2))
  }

  override def open(index: PandadbIndex, path: String = "", shardsNum: Int = 4): IndexHandler = {
    pandadbIndex = index
    this
  }

  override def destroy(): Unit = {
    indexStoreAPI.dropIndex(pandadbIndex.id)
  }

  override def close(): Unit = {
    indexStoreAPI.close()
  }

  override def updateIndex(array: Array[Byte], nodeId: Long, newValue: Array[Byte]): Unit = {
    indexStoreAPI.updateIndexRecord(pandadbIndex.id, array, nodeId, newValue)
  }

  override def deleteIndex(array: Array[Byte], nodeId: Long): Unit = {
    indexStoreAPI.deleteIndexRecord(pandadbIndex.id, array, nodeId)
  }
}
