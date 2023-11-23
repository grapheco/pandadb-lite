package org.grapheco.pandadb.APITest

import org.apache.commons.io.FileUtils
import org.grapheco.pandadb.APITest.RelationshipStoreAPITest.{nodeStore, relationshipStore}
import org.grapheco.pandadb.test.TestUtils
import org.grapheco.pandadb.serializer.{NodeSerializer, RelationshipSerializer}
import org.grapheco.pandadb.store.blob.BlobStoreAPI
import org.grapheco.pandadb.store.meta.DBNameMap
import org.grapheco.pandadb.store.meta.TypeManager.TypeId
import org.grapheco.pandadb.store.node.{NodeStoreAPI, StoredNodeWithProperty}
import org.grapheco.pandadb.store.relationship.{RelationshipStoreAPI, StoredRelationshipWithProperty}
import org.grapheco.pandadb.store.storage.{KeyValueDB, RocksDBStorage}
import org.junit.{After, AfterClass, Assert, Before, BeforeClass, Test}

import java.io.File

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 10:07 上午 2022/2/5
 * @Modified By:
 */

object RelationshipStoreAPITest {
  val outputRoot: String = s"${TestUtils.getModuleRootPath}/testOutput/relationshipStoreTest"
  var metaDB: KeyValueDB = _
  var nodeStore: NodeStoreAPI = _
  var blobStoreDB: KeyValueDB = _

  var relationshipStore: RelationshipStoreAPI = _

  @BeforeClass
  def onStart(): Unit = {
    val file: File = new File(s"${outputRoot}")
    if (file.exists()) FileUtils.deleteDirectory(file)

    metaDB = RocksDBStorage.getDB(s"${outputRoot}/${DBNameMap.nodeMetaDB}")
    blobStoreDB = RocksDBStorage.getDB(s"${outputRoot}/${DBNameMap.unstructuredDB}")
    nodeStore = new NodeStoreAPI(s"${outputRoot}/${DBNameMap.nodeDB}", "default",
      s"${outputRoot}/${DBNameMap.nodeLabelDB}", "default", metaDB, new BlobStoreAPI(blobStoreDB))
    relationshipStore = new RelationshipStoreAPI(s"${outputRoot}/${DBNameMap.relationDB}", "default",
      s"${outputRoot}/${DBNameMap.inRelationDB}", "default", s"${outputRoot}/${DBNameMap.outRelationDB}", "default",
      s"${outputRoot}/${DBNameMap.relationLabelDB}", "default", metaDB)
  }
  @AfterClass
  def onClose(): Unit = {
    nodeStore.close()
    relationshipStore.close()

    val file: File = new File(s"${outputRoot}")
    if (file.exists()) FileUtils.deleteDirectory(file)
  }
}
class RelationshipStoreAPITest {
  val labelIds1: Array[Int] = Array(1, 2)
  val labelIds2: Array[Int] = Array(2)
  val props1: Map[Int, Any] = Map(1 -> 1l, 2 -> "bluejoe", 3 -> 1979.12, 4-> "cnic")
  val props2: Map[Int, Any] = Map(2 -> "Airzihao", 3 -> 1994.11, 4 -> "cnic")
  val node1InBytes: Array[Byte] = NodeSerializer.encodeNodeWithProperties(1l, labelIds1, props1)
  val node2InBytes: Array[Byte] = NodeSerializer.encodeNodeWithProperties(2l, labelIds2, props2)

  val propOfRel1: Map[Int, Any] = Map(100 -> 2017)
  val propOfRel2: Map[Int, Any] = Map(101 -> "2022")
  val type1Id: TypeId = 666
  val type2Id: TypeId = 777
  val rel1InBytes: Array[Byte] = RelationshipSerializer.encodeRelationship(12l, 1l, 2l, type1Id, propOfRel1)
  val rel2InBytes: Array[Byte] = RelationshipSerializer.encodeRelationship(21l, 2l, 1l, type2Id, propOfRel2)

  @After
  def cleanStore(): Unit = {
    nodeStore.deleteNode(1l)
    nodeStore.deleteNode(2l)
    relationshipStore.deleteRelation(12l)
    relationshipStore.deleteRelation(21l)
  }

  @Test
  def createAndDeleteTest(): Unit = {
    nodeStore.addNode(new StoredNodeWithProperty(1l, labelIds1, node1InBytes))
    nodeStore.addNode(new StoredNodeWithProperty(2l, labelIds2, node2InBytes))
    Assert.assertFalse(relationshipStore.allRelations().hasNext)
    relationshipStore.addRelation(new StoredRelationshipWithProperty(12l, 1l, 2l, type1Id, rel1InBytes))
    relationshipStore.addRelation(new StoredRelationshipWithProperty(21l, 2l, 1l, type2Id, rel2InBytes))
    Assert.assertEquals(2, relationshipStore.allRelations().length)
    relationshipStore.deleteRelation(12l)
    Assert.assertEquals(1, relationshipStore.allRelations().length)
    relationshipStore.deleteRelation(21l)
    Assert.assertEquals(0, relationshipStore.allRelations().length)
  }

  @Test
  def typeTest(): Unit = {
    nodeStore.addNode(new StoredNodeWithProperty(1l, labelIds1, node1InBytes))
    nodeStore.addNode(new StoredNodeWithProperty(2l, labelIds2, node2InBytes))
    relationshipStore.addRelation(new StoredRelationshipWithProperty(12l, 1l, 2l, type1Id, rel1InBytes))
    relationshipStore.addRelation(new StoredRelationshipWithProperty(21l, 2l, 1l, type2Id, rel2InBytes))
    relationshipStore.allRelationTypes()
  }

}
