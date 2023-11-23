package org.grapheco.pandadb.APITest

import org.apache.commons.io.FileUtils
import org.grapheco.pandadb.SerializerTest.SerializerTestBase
import org.grapheco.pandadb
import org.grapheco.pandadb.serializer.NodeSerializer
import org.grapheco.pandadb.store.blob.BlobStoreAPI
import org.grapheco.pandadb.store.meta.DBNameMap
import org.grapheco.pandadb.store.node.{NodeStoreAPI, StoredNodeWithProperty}
import org.grapheco.pandadb.store.storage.{KeyValueDB, RocksDBStorage}
import org.grapheco.pandadb.test.TestUtils
import org.junit.{After, Assert, Before, Test}

import java.io.File

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 10:18 上午 2022/2/2
 * @Modified By: LianxinGao
 */

class NodeStoreAPITest {
  val outputRoot: String = s"${TestUtils.getModuleRootPath}/testOutput/nodeStoreTest"
  var metaDB: KeyValueDB = _
  var nodeStore: NodeStoreAPI = _
  var blobStoreDB: KeyValueDB = _

  val labelIds1: Array[Int] = Array(1, 2)
  val labelIds2: Array[Int] = Array(2)
  val props1: Map[Int, Any] = Map(1 -> 1l, 2 -> "bluejoe", 3 -> 1979.12, 4-> "cnic")
  val props2: Map[Int, Any] = Map(2 -> "Airzihao", 3 -> 1994.11, 4 -> "cnic")
  val node1InBytes: Array[Byte] = NodeSerializer.encodeNodeWithProperties(1l, labelIds1, props1)
  val node2InBytes: Array[Byte] = NodeSerializer.encodeNodeWithProperties(2l, labelIds2, props2)

  @Before
  def init(): Unit ={
    val file: File = new File(s"${outputRoot}")
    if (file.exists()) FileUtils.deleteDirectory(file)

    metaDB = RocksDBStorage.getDB(s"${outputRoot}/${DBNameMap.nodeMetaDB}")
    blobStoreDB = RocksDBStorage.getDB(s"${outputRoot}/${DBNameMap.unstructuredDB}")
    nodeStore = new NodeStoreAPI(s"${outputRoot}/${DBNameMap.nodeDB}", "default",
      s"${outputRoot}/${DBNameMap.nodeLabelDB}", "default", metaDB, new BlobStoreAPI(blobStoreDB))
  }

  @After
  def close(): Unit = {
    nodeStore.close()
    val file: File = new File(s"${outputRoot}")
    if (file.exists()) FileUtils.deleteDirectory(file)
  }

  @Test
  def createAndDeleteTest(): Unit = {
    nodeStore.addNode(new StoredNodeWithProperty(1l, labelIds1, node1InBytes))
    nodeStore.addNode(new StoredNodeWithProperty(2l, labelIds2, node2InBytes))
    Assert.assertEquals(2, nodeStore.allNodes().length)

    nodeStore.deleteNode(3l)
    Assert.assertEquals(2, nodeStore.allNodes().length)
    nodeStore.deleteNode(1l)
    Assert.assertEquals(1, nodeStore.allNodes().length)
    nodeStore.deleteNode(2l)
    Assert.assertFalse(nodeStore.allNodes().hasNext)
  }

  @Test
  def labelsTest(): Unit = {
    nodeStore.addNode(new StoredNodeWithProperty(1l, labelIds1, node1InBytes))
    nodeStore.addNode(new StoredNodeWithProperty(2l, labelIds2, node2InBytes))

    Assert.assertArrayEquals(labelIds1, nodeStore.getNodeById(1l).get.labelIds)
    nodeStore.nodeAddLabel(1l, 3)
    Assert.assertArrayEquals(Array(1, 2, 3), nodeStore.getNodeById(1l).get.labelIds)
    nodeStore.nodeRemoveLabel(1l, 1)
    Assert.assertArrayEquals(Array(2, 3), nodeStore.getNodeById(1l).get.labelIds)
    nodeStore.nodeRemoveLabel(1l, 2)
    nodeStore.nodeRemoveLabel(1l, 3)
    Assert.assertArrayEquals(Array.emptyIntArray, nodeStore.getNodeById(1l).get.labelIds)
  }

  @Test
  def propsTest(): Unit = {
    nodeStore.addNode(new StoredNodeWithProperty(1l, labelIds1, node1InBytes))
    nodeStore.addNode(new StoredNodeWithProperty(2l, labelIds2, node2InBytes))

    Assert.assertTrue(props2.sameElements(nodeStore.getNodeById(2l).get.properties))
    nodeStore.nodeSetProperty(2l, 4, "cas")
    Assert.assertEquals("cas", nodeStore.getNodeById(2l).get.properties(4))

    nodeStore.nodeRemoveProperty(2l, 4)
    Assert.assertEquals(2, nodeStore.getNodeById(2l).get.properties.size)
  }

  @Test
  def testGetNodeById(): Unit ={
    nodeStore.addNode(new StoredNodeWithProperty(1l, labelIds1, node1InBytes))
    nodeStore.addNode(new StoredNodeWithProperty(2l, labelIds2, node2InBytes))
    val node1 = nodeStore.getNodeById(1, 1)
    val node2 = nodeStore.getNodeById(1, 2)
    val node3 = nodeStore.getNodeById(2)
    Assert.assertEquals(node1.get, node2.get)
    Assert.assertEquals(node3.get, new StoredNodeWithProperty(2l, labelIds2, node2InBytes))
  }

  @Test
  def testGetLabelIds(): Unit ={
    nodeStore.addNode(new StoredNodeWithProperty(1l, labelIds1, node1InBytes))
    nodeStore.addNode(new StoredNodeWithProperty(2l, labelIds2, node2InBytes))
    val _labelIds1 = nodeStore.getNodeLabelsById(1)
    val _labelIds2 = nodeStore.getNodeLabelsById(2)
    Assert.assertTrue(_labelIds1 sameElements labelIds1)
    Assert.assertTrue(_labelIds2 sameElements labelIds2)
  }

  @Test
  def testNodeAddAndRemoveLabel(): Unit = {
    nodeStore.addNode(new StoredNodeWithProperty(1l, labelIds1, node1InBytes))
    nodeStore.nodeAddLabel(1, 233)
    var _labelIds = nodeStore.getNodeLabelsById(1)
    Assert.assertTrue(_labelIds sameElements labelIds1 ++ Array(233))

    nodeStore.nodeRemoveLabel(1, labelIds1.head)
    _labelIds = nodeStore.getNodeLabelsById(1)
    Assert.assertTrue(_labelIds sameElements labelIds1.tail ++ Array(233))
  }

  @Test
  def testDeleteNodes(): Unit ={
    nodeStore.addNode(new StoredNodeWithProperty(1l, labelIds1, node1InBytes))
    nodeStore.addNode(new StoredNodeWithProperty(2l, labelIds2, node2InBytes))
    Assert.assertEquals(2, nodeStore.allNodes().size)
    nodeStore.deleteNodes(Array(1L, 2L).toIterator)
    Assert.assertEquals(0, nodeStore.allNodes().size)
  }

  @Test
  def testDeleteNodesByLabel(): Unit ={
    nodeStore.addNode(new StoredNodeWithProperty(1l, labelIds1, node1InBytes))
    nodeStore.addNode(new StoredNodeWithProperty(2l, labelIds2, node2InBytes))
    Assert.assertEquals(2, nodeStore.allNodes().size)
    nodeStore.deleteNodesByLabel(2)
    Assert.assertEquals(0, nodeStore.allNodes().size)
  }

  @Test
  def serializeTest(): Unit ={
    val mapValue = Map(1->233, 2->"ABC", 3->true)
    val labelIds = Array(1,2,3)
    val slib = nodeStore.serializeLabelIdsToBytes(labelIds)
    val spb = nodeStore.serializePropertiesToBytes(mapValue)
    Assert.assertTrue(labelIds sameElements nodeStore.deserializeBytesToLabelIds(slib))
    val tool = new SerializerTestBase
    tool.propsEqual(mapValue, nodeStore.deserializeBytesToProperties(spb))
  }
}
