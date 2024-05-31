package org.grapheco.pandadb.store.node

import org.grapheco.lynx.cypherplus.{Blob, LynxBlob}
import org.grapheco.pandadb.blob.{BlobIdGenerator, BlobWithId}
import org.grapheco.pandadb.serializer.SpecialID._
import org.grapheco.pandadb.serializer.{BaseSerializer, NodeSerializer}
import org.grapheco.pandadb.store.blob.{BlobStoreAPI, BlobStoreTransactionAPI}
import org.grapheco.pandadb.store.meta.TypeManager.{LabelId, NodeId, PropertyId}
import org.grapheco.pandadb.store.meta.{DBNameMap, NodeLabelNameStore, NodeMetaStore, NodeMetaStoreTransaction, PropertyNameStore}
import org.grapheco.pandadb.store.storage.{KeyValueDB, KeyValueDBTransaction, RocksDBStorage, RocksDBStorageTX}
import org.grapheco.pandadb.store.transaction.{InternalTransaction, InternalTransactionStore}
import org.rocksdb.{ColumnFamilyHandle, WriteBatch, WriteOptions}

import scala.collection.mutable

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 12:14 下午 2022/1/29
 * @Modified By:
 */
// NodeStoreAPI is supplied for the Query Engine

class NodeStoreAPI(nodeDBPath: String, nodeDBConfigPath: String,
                   nodeLabelDBPath: String, nodeLabelConfigPath: String,
                   nodeMetaDB: KeyValueDB) extends InternalTransactionStore {
  def this(dbPath: String, rocksdbCfgPath: String = "default", metaDB: KeyValueDB) {
    this(s"${dbPath}/${DBNameMap.nodeDB}", rocksdbCfgPath
      , s"${dbPath}/${DBNameMap.nodeLabelDB}", rocksdbCfgPath
      , metaDB)
  }
  private val nodeDB = RocksDBStorage.getTXDB(nodeDBPath, rocksdbConfigPath = nodeDBConfigPath)
  private val nodeStore = new NodeStore(nodeDB)
  private val nodeLabelDB = RocksDBStorage.getTXDB(nodeLabelDBPath, rocksdbConfigPath = nodeLabelConfigPath)
  private val nodeLabelStore = new NodeLabelStore(nodeLabelDB)

  private val nodeLabelNameStore = new NodeLabelNameStore(nodeMetaDB)
  private val propertyNameStore = new PropertyNameStore(nodeMetaDB)

  def getDBs(): mutable.Map[String, RocksDBStorageTX] = mutable.Map("nodeDB" -> nodeDB, "nodeLabelDB" -> nodeLabelDB)

  def allLabels(): Array[String] = nodeLabelNameStore.mapString2Int.keys.toArray
  def allLabelIds(): Array[Int] = nodeLabelNameStore.mapInt2String.keys.toArray
  def getLabelName(labelId: Int): Option[String] = nodeLabelNameStore.key(labelId)
  def getLabelId(labelName: String): Option[Int] = nodeLabelNameStore.id(labelName)
  def getLabelIds(labelNames: Set[String]): Set[Int] = nodeLabelNameStore.ids(labelNames)
  def addLabel(labelName: String): Int = nodeLabelNameStore.getOrAddId(labelName)
  def allPropertyKeys(): Array[String] = propertyNameStore.mapString2Int.keys.toArray
  def allPropertyKeyIds(): Array[Int] = propertyNameStore.mapInt2String.keys.toArray
  def getPropertyKeyName(keyId: Int): Option[String] = propertyNameStore.key(keyId)
  def getPropertyKeyId(keyName: String): Option[Int] = propertyNameStore.id(keyName)
  def addPropertyKey(keyName: String): Int = propertyNameStore.getOrAddId(keyName)

  def beginTransaction(): NodeStoreTransactionAPI = {
    val nodeLabelTX: NodeLabelTX = nodeLabelStore.beginTransaction()
    new NodeStoreTransactionAPI(nodeStore = nodeStore.beginTransaction(), nodeLabelTX
      , nodeLabelNameStore, propertyNameStore
      , nodeDB = nodeDB, nodeLabelDB = nodeLabelDB, nodeDBPath = nodeDBPath)
  }

  def close(): Unit = {
    nodeStore.close()
    nodeLabelStore.close()
    nodeMetaDB.close()
  }
}


class NodeStoreTransactionAPI(nodeStore: NodeStoreTransaction, nodeLabelTX: NodeLabelTX
                              , nodeLabelName: NodeLabelNameStore
                              , propertyName: PropertyNameStore
                              , nodeDB: RocksDBStorageTX
                              , nodeLabelDB: RocksDBStorageTX, nodeDBPath: String) extends InternalTransaction
  with NodeStoreSPI {

  private val nodeLabelStore = nodeLabelTX.nodeLabelStoreTransaction
  private val idGenerator = nodeLabelTX.idGenerator

  private val writeOptions = new WriteOptions()
  writeOptions.setDisableWAL(true)
  writeOptions.setSync(false)

  val NONE_LABEL_ID: Int = 0

  override def commit(): Unit = {
    nodeStore.commit()
    nodeLabelTX.commit()
  }
  override def rollback(): Unit = {
    nodeStore.rollback()
    nodeLabelTX.rollback()
  }

  override def close(): Unit = {
    nodeStore.close()
    nodeLabelTX.close()
  }

  def getDBPath() = nodeDBPath

  override def allLabels(): Array[String] = nodeLabelName.mapString2Int.keys.toArray

  override def allLabelIds(): Array[Int] = nodeLabelName.mapInt2String.keys.toArray

  override def getLabelName(labelId: Int): Option[String] = nodeLabelName.key(labelId)

  override def getLabelId(labelName: String): Option[Int] = nodeLabelName.id(labelName)

  override def getLabelIds(labelNames: Set[String]): Set[Int] = nodeLabelName.ids(labelNames)

  override def addLabel(labelName: String): Int = nodeLabelName.getOrAddId(labelName)

  override def allPropertyKeys(): Array[String] = propertyName.mapString2Int.keys.toArray

  override def allPropertyKeyIds(): Array[Int] = propertyName.mapInt2String.keys.toArray

  override def getPropertyKeyName(keyId: Int): Option[String] = propertyName.key(keyId)

  override def getPropertyKeyId(keyName: String): Option[Int] = propertyName.id(keyName)

  override def addPropertyKey(keyName: String): Int = propertyName.getOrAddId(keyName)

  override def getNodeById(nodeId: Long): Option[StoredNodeWithProperty] = {
    nodeLabelStore.get(nodeId).map(nodeStore.get(nodeId, _).get)
  }

  override def getNodeById(nodeId: Long, label: Int): Option[StoredNodeWithProperty] =
    nodeStore.get(nodeId, label)

  override def getPropsByLabel(labelId: LabelId, propId: PropertyId): Iterator[(Array[Byte], Long)] = {
    nodeStore.getPropsByLabel(labelId, propId)
  }

  override def getNodeLabelsById(nodeId: Long): Array[Int] = nodeLabelStore.getAll(nodeId)

  override def hasLabel(nodeId: Long, label: Int): Boolean = nodeLabelStore.exist(nodeId, label)

  override def nodeAddLabel(nodeId: Long, labelId: Int): Int = {
    var addLabelCount = 0
    getNodeById(nodeId)
      .foreach { node =>
        val labels = nodeLabelStore.getAll(nodeId)
        if (!labels.contains(labelId)) {
          nodeLabelStore.set(nodeId, labelId)
          nodeStore.set(labelId, node)
          // if node is nonLabel node, delete it
          if (node.labelIds.isEmpty) {
            nodeLabelStore.delete(nodeId, NONE_LABEL_ID)
            nodeStore.delete(nodeId, NONE_LABEL_ID)
          }
          addLabelCount += 1
        }
      }
    addLabelCount
  }

  override def nodeRemoveLabel(nodeId: Long, labelId: Int): Int = {
    var decreaseLabelCount = 0
    nodeStore.get(nodeId, labelId)
      .foreach { node =>
        val labels = nodeLabelStore.getAll(nodeId)
        if (labels.contains(labelId)) {
          // if a node has only one label, add NONE_LABEL_ID after delete it
          if (node.labelIds.length == 1) {
            nodeLabelStore.set(nodeId, NONE_LABEL_ID)
            nodeStore.set(NONE_LABEL_ID, node)
          }
          if (node.labelIds.length > 1){
            nodeStore.updateLabels(nodeId, labels.filter(_!=labelId))
          }
          nodeLabelStore.delete(node.id, labelId)
          nodeStore.delete(nodeId, labelId)

          decreaseLabelCount += 1
        }
      }
    decreaseLabelCount
  }

  override def nodeSetProperty(nodeId: Long, propertyKeyId: Int, propertyValue: Any): Unit = {
    val labels = nodeLabelStore.getAll(nodeId)
    nodeStore.set(nodeId, labels, Map(propertyKeyId -> BaseSerializer.encodeAny(propertyValue)))
  }

  override def nodeRemoveProperty(nodeId: Long, propertyKeyId: Int): Any = {
    val labels = nodeLabelStore.getAll(nodeId)
    nodeStore.deleteByPropertyId(nodeId, labels, propertyKeyId)
  }

  override def addNode(node: StoredNodeWithProperty): Unit = {
    if (node.labelIds != null && node.labelIds.length > 0) {
      nodeStore.set(node)
      nodeLabelStore.set(node.id, node.labelIds)
    }
    else {
      nodeStore.set(NONE_LABEL_ID, node)
      nodeLabelStore.set(node.id, NONE_LABEL_ID)
    }
  }

  override def addNode(nodeId: NodeId, labelIds: Array[Int], props: Map[Int, Any]): Unit = {
//    val blobs = new mutable.HashMap[PropertyId, Array[BlobWithId]]()
//    val propsWithBlobId: Map[Int, Array[Byte]] = props.map {
//      case (key, value) =>
//        value match {
//          case blobImpl: Blob => {
//            val blobId = BlobIdGenerator.generateBlobId(blobImpl)
//            val blobWithId: BlobWithId = BlobWithId(blobId, blobImpl)
//            blobs.put(key, Array(blobWithId))
//            (key, BaseSerializer.encodeAny(blobWithId))
//          }
//          case blobImplArr:List[LynxBlob]=>{
//            val blobWithIds: Array[BlobWithId] = blobImplArr.map(item => BlobWithId(BlobIdGenerator.generateBlobId(item.blob), item.blob)).toArray
//            blobs.put(key, blobWithIds)
//            (key, BaseSerializer.encodeAny(blobWithIds))
//          }
//          case blobImplArr: Array[Blob] => {
//            val blobWithIds: Array[BlobWithId] = blobImplArr.map(item => BlobWithId(BlobIdGenerator.generateBlobId(item), item))
//            blobs.put(key, blobWithIds)
//            (key, BaseSerializer.encodeAny(blobWithIds))
//          }
//          case _ => (key, BaseSerializer.encodeAny())
//        }
//    }
//    if (blobs.nonEmpty) {
//      blobStore.putBlobs(nodeId, blobs.flatMap(_._2))
//    }
//    addNode(new StoredNodeWithProperty(nodeId, labelIds, propsWithBlobId))
  }

  override def allNodes(): Iterator[StoredNodeWithProperty] = nodeStore.all()
  override def nodesCount: Long = nodeLabelStore.getNodesCount

  override def getNodesByLabel(labelId: Int): Iterator[StoredNodeWithProperty] = nodeStore.getNodesByLabel(labelId)

  override def getNodeById(nodeId: Long, label: Option[Int]): Option[StoredNodeWithProperty] =
    label.map(getNodeById(nodeId, _)).getOrElse(getNodeById(nodeId))

  override def getNodeIdsByLabel(labelId: Int): Iterator[Long] = nodeStore.getNodeIdsByLabel(labelId)

  override def deleteNode(nodeId: Long): Unit = {
    nodeLabelStore.getAll(nodeId)
      .foreach(nodeStore.delete(nodeId, _))
    nodeLabelStore.delete(nodeId)
  }

  override def deleteNodes(nodeIDs: Iterator[NodeId]): Int = {
//    val nodes = new mutable.HashMap[NodeId, StoredNodeWithProperty]
    var size = 0
    val nodesWB = new WriteBatch()
    val labelWB = new WriteBatch()
    nodeIDs.foreach(nid => {
      val labelIds = nodeLabelStore.getAll(nid)
      val node = nodeStore.get(nid, labelIds(0))
      var props = Map.empty[Int, Array[Byte]]
      if (node.isDefined) {
        size += 1
        props = node.get.props
      }
      labelIds.foreach(lid => {
        props.foreach(propKeyId => nodesWB.delete(nodeDB.getCFHandler(NodeSerializer.encodeShardKey(lid)).asInstanceOf[ColumnFamilyHandle]
          ,NodeSerializer.encodeNodeKey(nid,propKeyId._1)))
        nodesWB.delete(nodeDB.getCFHandler(NodeSerializer.encodeShardKey(lid)).asInstanceOf[ColumnFamilyHandle],
          NodeSerializer.encodeNodeKey(nid,PROP_LABEL_ID))
        labelWB.delete(NodeSerializer.encodeNodeLabelKey(nid, lid))
      })
    })
//    nodeDB.write(writeOptions, nodesWB) //TODO Important! to guarantee atomic
//    nodeLabelDB.write(writeOptions, labelWB) //TODO Important! to guarantee atomic
    nodeStore.write(nodesWB)
    nodeLabelStore.write(labelWB)
    nodeDB.compactRange(null, null)
    nodeLabelDB.compactRange(null, null)
    size
  }

  // big cost
  override def deleteNodesByLabel(labelId: Int): Unit = {
    val nodesWB = new WriteBatch()
    val labelWB = new WriteBatch()
    nodeStore.getNodesByLabel(labelId)
      .foreach {
        node =>
          val labels = node.labelIds.filter(_!=labelId)
          labels.foreach(label =>{
            node.props.keys.foreach(propKey => nodesWB.delete(nodeDB.getCFHandler(NodeSerializer.encodeShardKey(label)).asInstanceOf[ColumnFamilyHandle]
              , NodeSerializer.encodeNodeKey(node.id,propKey)))
            nodesWB.delete(nodeDB.getCFHandler(NodeSerializer.encodeShardKey(label)).asInstanceOf[ColumnFamilyHandle]
              , NodeSerializer.encodeNodeKey(node.id, PROP_LABEL_ID))
            labelWB.delete(NodeSerializer.encodeNodeLabelKey(node.id, label))
          })
      }
    nodeStore.write(nodesWB)
    nodeLabelStore.write(labelWB)
    nodeStore.deleteByLabel(labelId)
    nodeDB.compactRange(null, null)
    nodeLabelDB.compactRange(null, null)
  }

  override def newNodeId(): Long = {
    idGenerator.nextId()
  }

  override def refreshMeta(): Unit = {

  }

  override def cleanData(): Unit = {

  }

  override def serializeLabelIdsToBytes(labelIds: Array[Int]): Array[Byte] = {
    BaseSerializer.encodeArray(labelIds)
  }

  override def deserializeBytesToLabelIds(bytes: Array[Byte]): Array[Int] = {
    NodeSerializer.decodeNodeLabelIds(bytes)
  }

  override def serializePropertiesToBytes(properties: Map[Int, Any]): Array[Byte] = ???

  override def deserializeBytesToProperties(bytes: Array[Byte]): Map[Int, Any] = {
    BaseSerializer.decodePropMap(bytes)
  }

  def getDBs(): mutable.Map[String, RocksDBStorageTX] = mutable.Map("nodeDB" -> nodeDB, "nodeLabelDB" -> nodeLabelDB)

}
