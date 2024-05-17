package org.grapheco.pandadb.store.node

import org.grapheco.lynx.cypherplus.{Blob, LynxBlob}
import org.grapheco.pandadb.blob.{BlobIdGenerator, BlobPointer, BlobWithId}
import org.grapheco.pandadb.serializer.SpecialID._
import org.grapheco.pandadb.serializer.{BaseSerializer, NodeSerializer}
import org.grapheco.pandadb.store.blob.BlobStoreAPI
import org.grapheco.pandadb.store.meta.TypeManager.{NodeId, PropertyId, LabelId}
import org.grapheco.pandadb.store.meta.{DBNameMap, IdGenerator, NodeLabelNameStore, PropertyNameStore}
import org.grapheco.pandadb.store.storage.{KeyValueDB, RocksDBStorage}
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
                   metaDB: KeyValueDB, blobStore :BlobStoreAPI) extends NodeStoreSPI {

  private val nodeDB = RocksDBStorage.getDB(nodeDBPath, rocksdbConfigPath = nodeDBConfigPath)
  private val writeOptions = new WriteOptions()
  writeOptions.setDisableWAL(true)
  writeOptions.setIgnoreMissingColumnFamilies(true)
  writeOptions.setSync(false)
  private val nodeStore = new NodeStore(nodeDB)
  private val nodeLabelDB = RocksDBStorage.getDB(nodeLabelDBPath, rocksdbConfigPath = nodeLabelConfigPath)
  private val nodeLabelStore = new NodeLabelStore(nodeLabelDB)
  private val nodeLabelName = new NodeLabelNameStore(metaDB)
  private val propertyName = new PropertyNameStore(metaDB)
  private val idGenerator = new IdGenerator(nodeLabelDB, 200)

  val NONE_LABEL_ID: Int = 0

  def this(dbPath: String, rocksdbCfgPath: String = "default", metaDB: KeyValueDB, blobStore: BlobStoreAPI) {
    this(s"${dbPath}/${DBNameMap.nodeDB}", rocksdbCfgPath, s"${dbPath}/${DBNameMap.nodeLabelDB}", rocksdbCfgPath, metaDB, blobStore)
  }

  override def getDBPath() = nodeDBPath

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
    val blobs = new mutable.HashMap[PropertyId, Array[BlobWithId]]()
    val value: Any = propertyValue match {
      case blobImpl: Blob =>
        val blobWithIds = Array(BlobWithId(BlobIdGenerator.generateBlobId(blobImpl), blobImpl))
        blobs.put(propertyKeyId, blobWithIds)
        blobWithIds(0)
      case blobImplArr: List[_] => {
        var blobWithIds: Array[BlobWithId] = Array.empty
        if (blobImplArr.forall(_.isInstanceOf[LynxBlob])) {
          blobWithIds = blobImplArr.map(item => BlobWithId(BlobIdGenerator.generateBlobId(item.asInstanceOf[LynxBlob].blob), item.asInstanceOf[LynxBlob].blob)).toArray
          blobs.put(propertyKeyId, blobWithIds)
        }
        blobWithIds
      }
      case blobImplArr: Array[_] =>
        var blobWithIds: Array[BlobWithId] = Array.empty
        if (blobImplArr.forall(_.isInstanceOf[Blob])) {
          blobWithIds = blobImplArr.map(blob => BlobWithId(BlobIdGenerator.generateBlobId(blob.asInstanceOf[Blob]), blob.asInstanceOf[Blob]))
          blobs.put(propertyKeyId, blobWithIds)
        }
        blobWithIds
      case _ => propertyValue
    }
    if (blobs.nonEmpty) {
      blobStore.putBlobs(nodeId, blobs.flatMap(_._2))
    }
    val labels = nodeLabelStore.getAll(nodeId)
    nodeStore.set(nodeId, labels, Map(propertyKeyId -> BaseSerializer.encodeAny(value)))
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
    val blobs = new mutable.HashMap[PropertyId, Array[BlobWithId]]()
    val propsWithBlobId: Map[Int, Array[Byte]] = props.map {
      case (key, value) =>
        value match {
          case blobImpl: Blob => {
            val blobId = BlobIdGenerator.generateBlobId(blobImpl)
            val blobWithId: BlobWithId = BlobWithId(blobId, blobImpl)
            blobs.put(key, Array(blobWithId))
            (key, BaseSerializer.encodeAny(blobWithId))
          }
          case blobImplArr:List[LynxBlob]=>{
            val blobWithIds: Array[BlobWithId] = blobImplArr.map(item => BlobWithId(BlobIdGenerator.generateBlobId(item.blob), item.blob)).toArray
            blobs.put(key, blobWithIds)
            (key, BaseSerializer.encodeAny(blobWithIds))
          }
          case blobImplArr: Array[Blob] => {
            val blobWithIds: Array[BlobWithId] = blobImplArr.map(item => BlobWithId(BlobIdGenerator.generateBlobId(item), item))
            blobs.put(key, blobWithIds)
            (key, BaseSerializer.encodeAny(blobWithIds))
          }
          case _ => (key, BaseSerializer.encodeAny())
        }
    }
    if (blobs.nonEmpty) {
      blobStore.putBlobs(nodeId, blobs.flatMap(_._2))
    }
    addNode(new StoredNodeWithProperty(nodeId, labelIds, propsWithBlobId))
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
    nodeDB.write(writeOptions, nodesWB) //TODO Important! to guarantee atomic
    nodeLabelDB.write(writeOptions, labelWB) //TODO Important! to guarantee atomic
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
    nodeStore.deleteByLabel(labelId)
    nodeDB.write(writeOptions, nodesWB)
    nodeLabelDB.write(writeOptions, labelWB)
    nodeDB.compactRange(null, null)
    nodeLabelDB.compactRange(null, null)
  }

  override def close(): Unit = {
    nodeDB.close()
    nodeLabelDB.close()
    metaDB.close()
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

  def getDBs(): mutable.Map[String, KeyValueDB] = mutable.Map("nodeDB" -> nodeDB, "nodeLabelDB" -> nodeLabelDB)
}
