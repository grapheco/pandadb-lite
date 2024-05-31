package org.grapheco.pandadb.APITest

import org.apache.commons.io.FileUtils
import org.grapheco.pandadb.APITest.RelationshipStoreAPITest.{nodeStore, relationshipStore}
import org.grapheco.pandadb.test.TestUtils
import org.grapheco.pandadb.serializer.{BaseSerializer, NodeSerializer, RelationshipSerializer}
import org.grapheco.pandadb.store.blob.BlobStoreAPI
import org.grapheco.pandadb.store.meta.DBNameMap
import org.grapheco.pandadb.store.meta.TypeManager.TypeId
import org.grapheco.pandadb.store.node.{NodeStoreAPI, NodeStoreTransactionAPI, StoredNodeWithProperty}
import org.grapheco.pandadb.store.relationship.{RelationshipPropertyStore, RelationshipStoreAPI, RelationshipStoreTX, StoredRelationship}
import org.grapheco.pandadb.store.storage.{KeyValueDB, RocksDBStorage, RocksDBStorageTX}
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
  var nodeStoreAPI: NodeStoreAPI = _

  var relationshipStoreAPI: RelationshipStoreAPI = _
  var nodeStore: NodeStoreTransactionAPI = _
  var relationshipStore: RelationshipStoreTX = _

  @BeforeClass
  def onStart(): Unit = {
    val file: File = new File(s"${outputRoot}")
    if (file.exists()) FileUtils.deleteDirectory(file)

    metaDB = RocksDBStorage.getDB(s"${outputRoot}/${DBNameMap.nodeMetaDB}")

    nodeStoreAPI = new NodeStoreAPI(s"${outputRoot}/${DBNameMap.nodeDB}", "default",
      s"${outputRoot}/${DBNameMap.nodeLabelDB}", "default", metaDB)
    nodeStore = nodeStoreAPI.beginTransaction()

    relationshipStoreAPI = new RelationshipStoreAPI(s"${outputRoot}/${DBNameMap.relationDB}", "default",
      s"${outputRoot}/${DBNameMap.inRelationDB}", "default", s"${outputRoot}/${DBNameMap.outRelationDB}", "default",
      s"${outputRoot}/${DBNameMap.relationLabelDB}", "default", metaDB)

    relationshipStore = relationshipStoreAPI.beginTransaction()
  }
  @AfterClass
  def onClose(): Unit = {
    nodeStore.commit()
    nodeStore.close()
    relationshipStore.commit()
    relationshipStore.close()

    nodeStoreAPI.close()
    relationshipStoreAPI.close()
    val file: File = new File(s"${outputRoot}")
    if (file.exists()) FileUtils.deleteDirectory(file)
  }
}
class RelationshipStoreAPITest {
  val labelIds1: Array[Int] = Array(1, 2)
  val labelIds2: Array[Int] = Array(2)
  val props1: Map[Int, Any] = Map(1 -> 1l, 2 -> "bluejoe", 3 -> 1979.12, 4-> "cnic")
  val props2: Map[Int, Any] = Map(2 -> "Airzihao", 3 -> 1994.11, 4 -> "cnic")
  val props1Bytes: Map[Int, Array[Byte]] = props1.map(kv => (kv._1, BaseSerializer.encodeAny(kv._2)))
  val props2Bytes: Map[Int, Array[Byte]] = props2.map(kv => (kv._1, BaseSerializer.encodeAny(kv._2)))

  val propOfRel1: Map[Int, Any] = Map(100 -> 2017)
  val propOfRel2: Map[Int, Any] = Map(101 -> "2022")
  val propOfRel1Bytes: Map[Int, Array[Byte]] = propOfRel1.map(kv => (kv._1, BaseSerializer.encodeAny(kv._2)))
  val propOfRel2Bytes: Map[Int, Array[Byte]] = propOfRel2.map(kv => (kv._1, BaseSerializer.encodeAny(kv._2)))
  val type1Id: TypeId = 666
  val type2Id: TypeId = 777

  @After
  def cleanStore(): Unit = {
    nodeStore.deleteNode(1l)
    nodeStore.deleteNode(2l)
    relationshipStore.deleteRelation(12l)
    relationshipStore.deleteRelation(21l)
    relationshipStore.deleteRelation(22l)
    relationshipStore.deleteRelation(23l)
  }

  @Test
  def createAndDeleteTest(): Unit = {
    nodeStore.addNode(new StoredNodeWithProperty(1l, labelIds1, props1Bytes))
    nodeStore.addNode(new StoredNodeWithProperty(2l, labelIds2, props2Bytes))
    Assert.assertFalse(relationshipStore.allRelations().hasNext)
    relationshipStore.addRelation(StoredRelationship(12l, 1l, 2l, type1Id, propOfRel1Bytes))
    relationshipStore.addRelation(StoredRelationship(21l, 2l, 1l, type2Id, propOfRel2Bytes))
    Assert.assertEquals(2, relationshipStore.allRelations().length)
    Assert.assertEquals(2, relationshipStore.allRelations(true).length)
    val sr1 = relationshipStore.getRelationById(12L).get
    val sr2 = relationshipStore.getRelationById(21L).get
    Assert.assertTrue(propOfRel1.sameElements(sr1.properties))
    Assert.assertTrue(propOfRel2.sameElements(sr2.properties))
    Assert.assertEquals((12l,1l,2l,666),(sr1.id,sr1.from,sr1.to,sr1.typeId))
    Assert.assertEquals((21l,2l,1l,777),(sr2.id,sr2.from,sr2.to,sr2.typeId))
    relationshipStore.deleteRelation(12l)
    Assert.assertEquals(1, relationshipStore.allRelations().length)
    Assert.assertEquals(1, relationshipStore.allRelations(true).length)
    relationshipStore.deleteRelation(21l)
    Assert.assertEquals(0, relationshipStore.allRelations().length)
    Assert.assertEquals(0, relationshipStore.allRelations(true).length)
  }

  @Test
  def setAndRemovePropsTest(): Unit ={
    nodeStore.addNode(new StoredNodeWithProperty(1l, labelIds1, props1Bytes))
    nodeStore.addNode(new StoredNodeWithProperty(2l, labelIds2, props2Bytes))
    Assert.assertFalse(relationshipStore.allRelations().hasNext)
    relationshipStore.addRelation(StoredRelationship(12l, 1l, 2l, type1Id, propOfRel1Bytes))
    relationshipStore.addRelation(StoredRelationship(21l, 2l, 1l, type2Id, propOfRel2Bytes))
    relationshipStore.relationSetProperty(12l,100,2024)
    relationshipStore.relationSetProperty(12l, propertyKeyId = 101, "2025")
    val propSet1: Map[Int, Any] = Map(101->"2025", 100 -> 2024)
    val storedRelationship1 = relationshipStore.getRelationById(12l).get
    Assert.assertTrue(propSet1.sameElements(storedRelationship1.properties))
    relationshipStore.relationRemoveProperty(12l, 100)
    val storedRelationship2 = relationshipStore.getRelationById(12l).get
    Assert.assertTrue(Map(101->"2025").sameElements(storedRelationship2.properties))
  }

  @Test
  def findRelationshipTest(): Unit ={
    nodeStore.addNode(new StoredNodeWithProperty(1l, labelIds1, props1Bytes))
    nodeStore.addNode(new StoredNodeWithProperty(2l, labelIds2, props2Bytes))
    nodeStore.addNode(new StoredNodeWithProperty(3l, labelIds2, props2Bytes))
    Assert.assertFalse(relationshipStore.allRelations().hasNext)
    relationshipStore.addRelation(StoredRelationship(12l, 1l, 2l, type1Id, propOfRel1Bytes))
    relationshipStore.addRelation(StoredRelationship(21l, 2l, 1l, type2Id, propOfRel2Bytes))
    relationshipStore.addRelation(StoredRelationship(22l, 2l, 3l, type2Id, propOfRel2Bytes))
    relationshipStore.addRelation(StoredRelationship(23l, 3l, 2l, type1Id, propOfRel2Bytes))
    relationshipStore.relationSetProperty(12l, 100, 2024)
    relationshipStore.relationSetProperty(12l, propertyKeyId = 101, "2025")
    Assert.assertTrue(relationshipStore.findToNodeIds(1l).next()==2l)
    Assert.assertTrue(relationshipStore.findToNodeIds(1l, type1Id).next()==2l)
    Assert.assertTrue(relationshipStore.findFromNodeIds(3l).next()==2)
    Assert.assertTrue(relationshipStore.findFromNodeIds(1l, type2Id).next()==2)

    Assert.assertEquals(2, relationshipStore.findOutRelations(Seq(1l,3l)).length)
    Assert.assertEquals(2, relationshipStore.findOutRelations(Seq(1l,3l)).length)
    Assert.assertEquals(3,relationshipStore.findOutRelationsWithType(Seq((1l,type1Id),(2l,type2Id)): _*).length)
    Assert.assertEquals(3,relationshipStore.findInRelationsWithType(Seq((1l,type2Id),(2l,type1Id)): _*).length)
    Assert.assertEquals(2, relationshipStore.findOutRelations(2l,Some(type2Id)).length)
    Assert.assertEquals(2, relationshipStore.findInRelations(2l,Some(type1Id)).length)
  }
}
