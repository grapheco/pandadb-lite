package org.grapheco.pandadb.store.index

import org.grapheco.pandadb.serializer.{ByteUtils, KeyConverter}
import org.grapheco.pandadb.store.meta.{DBNameMap, IdGenerator}
import org.grapheco.pandadb.store.storage.RocksDBStorage
import org.grapheco.pandadb.store.node.{NodeStoreSPI, StoredNodeWithProperty}

class NativePandaDBIndexHandler(indexStoreAPI: IndexStoreAPI) extends IndexHandler {

  private var pandadbIndex: PandadbIndex = null

  override def indexBatch(nodes: Iterator[StoredNodeWithProperty], forExactlySearch: Boolean): Unit = {
    val data: Iterator[(Any, Long)] = nodes.map(node => (node.properties.get(pandadbIndex.propertyIds.head).get, node.id))
    indexStoreAPI.insertIndexRecordBatch(pandadbIndex.id, data)
  }

  override def indexNode(node: StoredNodeWithProperty, forExactlySearch: Boolean): Unit = {
    val data = node.properties.get(pandadbIndex.propertyIds.head).get
    val nodeId = node.id
    indexStoreAPI.insertIndexRecord(pandadbIndex.id, data, nodeId)
  }

  override def search(terms: Map[String, String]): Iterator[Long] = {
    indexStoreAPI.find(pandadbIndex.id, terms.head._2)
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
}
