package org.grapheco.pandadb.store.node

import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.blob.{BlobId, BlobIdGenerator, BlobPointer, DispatchClient}
import org.grapheco.pandadb.serializer.{BaseSerializer, NodeSerializer}
import org.grapheco.pandadb.store.meta.TypeManager.{NodeId, PropertyId}
import org.grapheco.pandadb.store.meta.{DBNameMap, IdGenerator, NodeLabelNameStore, PropertyNameStore}
import org.grapheco.pandadb.store.storage.{KeyValueDB, RocksDBStorage}
import org.rocksdb.{WriteBatch, WriteOptions}

import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 12:14 下午 2022/1/29
 * @Modified By:
 */
// NodeStoreAPI is supplied for the Query Engine
class NodeStoreAPI(nodeDBPath: String, nodeDBConfigPath: String,
                   nodeLabelDBPath: String, nodeLabelConfigPath: String,
                   metaDB: KeyValueDB) extends NodeStoreSPI {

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
  lazy private val blobStore = DispatchClient

  val NONE_LABEL_ID: Int = 0

  def this(dbPath: String, rocksdbCfgPath: String = "default", metaDB: KeyValueDB) {
    this(s"${dbPath}/${DBNameMap.nodeDB}", rocksdbCfgPath, s"${dbPath}/${DBNameMap.nodeLabelDB}", rocksdbCfgPath, metaDB)
  }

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


  override def getNodeLabelsById(nodeId: Long): Array[Int] = nodeLabelStore.getAll(nodeId)

  override def hasLabel(nodeId: Long, label: Int): Boolean = nodeLabelStore.exist(nodeId, label)

  override def nodeAddLabel(nodeId: Long, labelId: Int): Int = {
    var addLabelCount = 0
    getNodeById(nodeId)
      .foreach { node =>
        if (!node.labelIds.contains(labelId)) {
          val labels = node.labelIds ++ Array(labelId)
          nodeLabelStore.set(nodeId, labelId)
          val nodeInBytes: Array[Byte] = NodeSerializer.encodeNodeWithProperties(node.id, labels, node.properties)
          nodeStore.set(new StoredNodeWithProperty(node.id, labels, nodeInBytes))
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
        if (node.labelIds.contains(labelId)) {
          val labels = node.labelIds.filter(_ != labelId)
          val nodeInBytes: Array[Byte] = NodeSerializer.encodeNodeWithProperties(node.id, labels, node.properties)
          val newNode = new StoredNodeWithProperty(node.id, labels, nodeInBytes)
          // if a node has only one label, add NONE_LABEL_ID after delete it
          if (node.labelIds.length == 1) {
            nodeLabelStore.set(nodeId, NONE_LABEL_ID)
            nodeStore.set(NONE_LABEL_ID, newNode)
          }
          nodeLabelStore.delete(node.id, labelId)
          nodeStore.set(newNode)
          nodeStore.delete(nodeId, labelId)
          decreaseLabelCount += 1
        }
      }
    decreaseLabelCount
  }

  override def nodeSetProperty(nodeId: Long, propertyKeyId: Int, propertyValue: Any): Unit = {
    val blobs = new mutable.ArrayBuffer[(BlobId, Blob)]()
    propertyValue match {
      case blobImpl: Blob =>
        blobs.append((BlobIdGenerator.generateBlobId(blobImpl), blobImpl))
      case blobImplArr: Array[Blob] =>
        blobImplArr.foreach(blobImpl => blobs.append((BlobIdGenerator.generateBlobId(blobImpl), blobImpl)))
      case _ =>
    }
    if (blobs.nonEmpty) {
      blobStore.putBlobs(nodeId, blobs.toIterator)
      blobStore.esClientAPI.saveBlobIds(nodeId, propertyKeyId, blobs.toArray.map(blobs => blobs._1))
    }
    getNodeById(nodeId)
      .foreach { node => {
        propertyValue match {
          case blobImpl: Blob => {
            val blobPointer: BlobPointer = BlobPointer()
            val nodeInBytes: Array[Byte] = NodeSerializer.encodeNodeWithProperties(node.id, node.labelIds,
              node.properties ++ Map(propertyKeyId -> blobPointer))
            nodeStore.set(new StoredNodeWithProperty(node.id, node.labelIds, nodeInBytes))
          }
          case blobImplArr: Array[Blob] => {
            val blobPointer: BlobPointer = BlobPointer()
            val nodeInBytes: Array[Byte] = NodeSerializer.encodeNodeWithProperties(node.id, node.labelIds,
              node.properties ++ Map(propertyKeyId -> blobPointer))
            nodeStore.set(new StoredNodeWithProperty(node.id, node.labelIds, nodeInBytes))
          }
          case _ => {
            val nodeInBytes: Array[Byte] = NodeSerializer.encodeNodeWithProperties(node.id, node.labelIds,
              node.properties ++ Map(propertyKeyId -> propertyValue))
            nodeStore.set(new StoredNodeWithProperty(node.id, node.labelIds, nodeInBytes))
          }
        }
      }
      }
  }

  override def nodeRemoveProperty(nodeId: Long, propertyKeyId: Int): Any = {
    val blobPropertyKeyId = new Array[PropertyId](1)
    getNodeById(nodeId)
      .foreach { node => {
        val propertyValue = node.properties.get(propertyKeyId).get
        val nodeInBytes: Array[Byte] =
          NodeSerializer.encodeNodeWithProperties(node.id, node.labelIds, node.properties - propertyKeyId)
        propertyValue match {
          case blobPointer: BlobPointer => blobPropertyKeyId(0) = propertyKeyId
          case _ =>
        }
        nodeStore.set(new StoredNodeWithProperty(node.id, node.labelIds, nodeInBytes))
      }
      }
    if (blobPropertyKeyId(0) != 0) {
      blobStore.rmBlobs(nodeId, blobPropertyKeyId(0))
      blobStore.esClientAPI.deleteBlobIds(nodeId, blobPropertyKeyId(0))
    }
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
    val blobIds = new ArrayBuffer[(Int, Array[BlobId])]()
    val blobs = new ArrayBuffer[(BlobId, Blob)]()
    val propsWithoutBlob: Map[Int, Any] = props.map {
      case (key, value) =>
        value match {
          case blobImpl: Blob => {
            val blobPointer: BlobPointer = BlobPointer()
            val blobId = BlobIdGenerator.generateBlobId(blobImpl)
            blobIds.append((key, Array(blobId)))
            blobs.append((blobId, blobImpl))
            (key, blobPointer)
          }
          case blobImplArr: Array[Blob] => {
            blobIds.append((key, blobImplArr.map(blob => BlobIdGenerator.generateBlobId(blob))))
            blobImplArr.foreach(blob => blobs.append((BlobIdGenerator.generateBlobId(blob), blob)))
            (key, BlobPointer())
          }
          case _ => (key, value)
        }
    }
    if (blobIds.nonEmpty) {
      blobStore.esClientAPI.saveBlobIdsWithIds(nodeId, blobIds.toArray)
      blobStore.putBlobs(nodeId, blobs.toIterator)
    }
    addNode(new StoredNodeWithProperty(nodeId, labelIds, propsWithoutBlob))
  }

  override def allNodes(): Iterator[StoredNodeWithProperty] = nodeStore.all()

  override def nodesCount: Long = nodeLabelStore.getNodesCount

  override def getNodesByLabel(labelId: Int): Iterator[StoredNodeWithProperty] = nodeStore.getNodesByLabel(labelId)

  override def getNodeById(nodeId: Long, label: Option[Int]): Option[StoredNodeWithProperty] =
    label.map(getNodeById(nodeId, _)).getOrElse(getNodeById(nodeId))

  override def getNodeIdsByLabel(labelId: Int): Iterator[Long] = nodeStore.getNodeIdsByLabel(labelId)

  override def deleteNode(nodeId: Long): Unit = {
    val labelIds = nodeLabelStore.getAll(nodeId)
    val node = nodeStore.get(nodeId, labelIds(0))
    labelIds.foreach { labelId =>
      nodeStore.delete(nodeId, labelId)
    }
    nodeLabelStore.delete(nodeId)
    if (node.isDefined) {
      val blobs = node.get.properties.filter(kv => kv._2.isInstanceOf[BlobPointer]).keys.map(key => (nodeId, key))
      if (blobs.nonEmpty) {
        blobStore.rmBlobs(blobs.toIterator)
        blobStore.esClientAPI.deleteBlobIdsWithIds(blobs.toIterator)
      }
    }
  }

  override def deleteNodes(nodeIDs: Iterator[NodeId]): Unit = {
    val nodes = new mutable.HashMap[NodeId, Option[StoredNodeWithProperty]]
    val nodesWB = new WriteBatch()
    val labelWB = new WriteBatch()
    nodeIDs.foreach(nid => {
      val labelIds = nodeLabelStore.getAll(nid)
      val node = nodeStore.get(nid, labelIds(0))
      nodes.put(nid, node)
      labelIds.foreach(lid => {
        nodesWB.delete(NodeSerializer.encodeNodeKey(nid, lid))
      })
      labelWB.deleteRange(NodeSerializer.encodeNodeKey(nid, 0),
        NodeSerializer.encodeNodeKey(nid, -1))
    })
    nodeDB.write(writeOptions, nodesWB) //TODO Important! to guarantee atomic
    nodeLabelDB.write(writeOptions, labelWB) //TODO Important! to guarantee atomic
    rmBlobs(nodes)
  }

  // big cost
  override def deleteNodesByLabel(labelId: Int): Unit = {
    val nodes = new mutable.HashMap[NodeId, Option[StoredNodeWithProperty]]
    nodeStore.getNodeIdsByLabel(labelId)
      .foreach {
        nodeid =>
          val labelIds = nodeLabelStore.getAll(nodeid)
          val node = nodeStore.get(nodeid, labelIds(0))
          nodes.put(nodeid, node)
          labelIds
            .foreach { lid =>
              nodeStore.delete(nodeid, lid)
            }
          nodeLabelStore.delete(nodeid)
      }
    nodeStore.deleteByLabel(labelId)
    rmBlobs(nodes)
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

  override def serializePropertiesToBytes(properties: Map[Int, Any]): Array[Byte] = {
    NodeSerializer.encodeNodeProperties(properties)
  }

  override def deserializeBytesToProperties(bytes: Array[Byte]): Map[Int, Any] = {
    BaseSerializer.decodePropMap(bytes)
  }

  def getDBs(): mutable.Map[String, KeyValueDB] = mutable.Map("nodeDB" -> nodeDB, "nodeLabelDB" -> nodeLabelDB)

  private def rmBlobs(nodes: mutable.HashMap[NodeId, Option[StoredNodeWithProperty]]): Unit = {
    val blobBuffer = new ArrayBuffer[(NodeId, PropertyId)]()
    nodes.foreach(node => {
      if (node._2.isDefined) {
        val blobs = node._2.get.properties.filter(kv => kv._2.isInstanceOf[BlobPointer]).keys.map(key => (node._1, key))
        blobs.foreach(blobBuffer += _)
      }
    })
    if (blobBuffer.nonEmpty) {
      blobStore.rmBlobs(blobBuffer.toIterator)
      blobStore.esClientAPI.deleteBlobIdsWithIds(blobBuffer.toIterator)
    }
  }
}
