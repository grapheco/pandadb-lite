package org.grapheco.pandadb.store.test

import org.grapheco.pandadb.serializer.{BaseSerializer, NodeSerializer, RelationshipSerializer}
import org.grapheco.pandadb.store.blob.BlobStoreAPI
import org.grapheco.pandadb.store.meta.DBNameMap
import org.grapheco.pandadb.store.meta.TypeManager.TypeId
import org.grapheco.pandadb.store.node.{NodeStoreAPI, StoredNodeWithProperty}
import org.grapheco.pandadb.store.relationship.{RelationshipStoreAPI, StoredRelationship}
import org.grapheco.pandadb.store.storage.{KeyValueDB, RocksDBStorage}
import org.junit.Assert

object RelaStoreAPITestTime {

  private var nodeMetaDB: KeyValueDB = _
  private var relationMetaDB: KeyValueDB = _

  private var nodeStore: NodeStoreAPI = _
  private var relationshipStore: RelationshipStoreAPI = _

  var blobStoreDB: KeyValueDB = _


  private def initDB(dbPath: String): Unit = {
    nodeMetaDB = RocksDBStorage.getDB(s"${dbPath}/${DBNameMap.nodeMetaDB}")
    relationMetaDB = RocksDBStorage.getDB(s"${dbPath}/${DBNameMap.relationMetaDB}")
    blobStoreDB = RocksDBStorage.getDB(s"${dbPath}/${DBNameMap.unstructuredDB}")

    val blobStore = new BlobStoreAPI(blobStoreDB)
    nodeStore = new NodeStoreAPI(s"${dbPath}/${DBNameMap.nodeDB}", "default",
      s"${dbPath}/${DBNameMap.nodeLabelDB}", "default", nodeMetaDB, blobStore)
    relationshipStore = new RelationshipStoreAPI(s"${dbPath}/${DBNameMap.relationDB}", "default",
      s"${dbPath}/${DBNameMap.inRelationDB}", "default", s"${dbPath}/${DBNameMap.outRelationDB}", "default",
      s"${dbPath}/${DBNameMap.relationLabelDB}", "default", relationMetaDB, blobStore)
  }

  var startTime = 0L
  var endTime = 0L
  var useTime = 0.0

  def apiUseTime(apiName:String,f: => Unit): Unit ={
    startTime = System.currentTimeMillis
    f
    endTime = System.currentTimeMillis
    useTime = (endTime - startTime).toDouble / 1000.toDouble
    println(apiName+"use time:"+useTime)
  }
  def allRelationTypes(): Unit ={
    val allRelationships = relationshipStore.allRelationTypes()
    Assert.assertTrue(allRelationships.contains("hasMember"))
  }
  def allRelationTypeIds(): Unit ={
    val allRelationshipIds = relationshipStore.allRelationTypeIds()
    Assert.assertTrue(allRelationshipIds.contains(12))
  }
  def relationCount(): Unit ={
    val number_relationships=relationshipStore.relationCount
    println(number_relationships)
  }
  def getRelationTypeName(): Unit ={
    val TypeName = relationshipStore.getRelationTypeName(12).get
    Assert.assertEquals(TypeName,"workAt")
  }
  def getRelationTypeId(): Unit ={
    val TypeId = relationshipStore.getRelationTypeId("workAt").get
    Assert.assertEquals(TypeId,12)
  }
  def addRelationType(): Unit ={
    val Type_id = relationshipStore.addRelationType("rele_test")
    Assert.assertEquals(relationshipStore.getRelationTypeName(Type_id).get,"rele_test")
  }
  def allPropertyKeys(): Unit ={
    val allPropertykeys = relationshipStore.allPropertyKeys()
    Assert.assertTrue(allPropertykeys.contains("classYear"))
  }
  def allPropertiesKeyIds(): Unit ={
    val allPropertiesKeyIds = relationshipStore.allPropertyKeyIds()
    Assert.assertTrue(allPropertiesKeyIds.contains(14))
  }
  def getPropertyKeyName(): Unit ={
    val keyName = relationshipStore.getPropertyKeyName(14).get
    println(keyName)
  }
  def getPropertyKeyId(): Unit ={
    val keyId = relationshipStore.getPropertyKeyId("birthday").get
  }
  def addPropertyKey(): Unit ={
    val keyId = relationshipStore.addPropertyKey("test_property")
  }
  def getRelationById(): Unit ={
    val rela = relationshipStore.getRelationById(401)
  }
  def relationSetProperty(): Unit ={
    relationshipStore.relationSetProperty(401,5,"test")
    Assert.assertEquals(relationshipStore.getRelationById(401).get.properties.get(5).get,"test")
  }
  def relationRemoveProperty(): Unit ={
    relationshipStore.relationRemoveProperty(401,5)
    Assert.assertFalse(relationshipStore.getRelationById(401).get.properties.keys.toArray.contains(5))
  }
  def findToNodeIds(): Unit ={

    val toNodeIds = relationshipStore.findToNodeIds(413194139622176L)
    Assert.assertTrue(toNodeIds.toArray.contains(226388279066664L))
  }
  def findToNodeIds1(): Unit ={
    val toNodeIds = relationshipStore.findToNodeIds(413194139622176L,6)
    Assert.assertTrue(toNodeIds.toArray.contains(226388279066664L))
  }
  def findFromNodeIds(): Unit ={
    val fromNodeIds = relationshipStore.findFromNodeIds(413194139622176L)
    Assert.assertTrue(fromNodeIds.toArray.contains(300000000000019L))
  }
  def findFromNodeIda1(): Unit ={
    val fromNodeIds = relationshipStore.findFromNodeIds(413194139622176L,6)
    Assert.assertTrue(fromNodeIds.toArray.contains(300000000000019L))
  }
  def addRelation(): Unit ={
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
    val rel1InBytes: Array[Byte] = RelationshipSerializer.encodeRelationship(12l, 1l, 2l, type1Id, propOfRel1)
    val rel2InBytes: Array[Byte] = RelationshipSerializer.encodeRelationship(21l, 2l, 1l, type2Id, propOfRel2)

    nodeStore.addNode(new StoredNodeWithProperty(1l, labelIds1, props1Bytes))
    nodeStore.addNode(new StoredNodeWithProperty(2l, labelIds2, props2Bytes))

    relationshipStore.addRelation(StoredRelationship(12l, 1l, 2l, type1Id, propOfRel1Bytes))
    relationshipStore.addRelation(StoredRelationship(21l, 2l, 1l, type2Id, propOfRel2Bytes))
    Assert.assertEquals(relationshipStore.getRelationById(100000l).get.from,1l)
  }

  def deleteRelation(): Unit ={
    relationshipStore.deleteRelation(100000l)
    Assert.assertEquals(relationshipStore.getRelationById(100000l),None)
  }
  def findOutRelations(): Unit ={

    val relas = relationshipStore.findOutRelations(413194139622176L)
    println(relas.toArray.length)
  }
  def findInRelations(): Unit ={
    val relas = relationshipStore.findOutRelations(413194139622176L)
    println(relas.toArray.length)
  }
  def findInRelationsBetween(): Unit ={
    val relas = relationshipStore.findInRelationsBetween(413194139622176L,413194139622176L)
    println(relas.toArray.length)
  }
  def findOutRelationsBetween(): Unit ={
    val relas = relationshipStore.findInRelationsBetween(413194139622176L,413194139622176L)
    println(relas.toArray.length)
  }
  def main(args: Array[String]): Unit = {
    initDB("/data/renhao/ldbc30DB/ldbc30DB.db")
    apiUseTime("allRelationTypes",allRelationTypes)
    apiUseTime("allRelationTypeIds",allRelationTypeIds)
    apiUseTime("relationCount",relationCount)
    apiUseTime("getRelationTypeName",getRelationTypeName)
    apiUseTime("getRelationTypeId",getRelationTypeId)
    apiUseTime("addRelationType",addRelationType)
    apiUseTime("allPropertyKeys",allPropertyKeys)
    apiUseTime("allPropertiesKeyIds",allPropertiesKeyIds)

    apiUseTime("getPropertyKeyName",getPropertyKeyName)
    apiUseTime("getPropertyKeyId",getPropertyKeyId)
    apiUseTime("addPropertyKey",addPropertyKey)
    apiUseTime("getRelationById",getRelationById)
    apiUseTime("relationSetProperty",relationSetProperty)
    apiUseTime("relationRemoveProperty",relationRemoveProperty)
    apiUseTime("findToNodeIds",findToNodeIds)
    apiUseTime("findToNodeIds1",findToNodeIds1)
    apiUseTime("findFromNodeIds",findFromNodeIds)
    apiUseTime("findFromNodeIda1",findFromNodeIda1)
    apiUseTime("addRelation",addRelation)

    apiUseTime("deleteRelation",deleteRelation)
    apiUseTime("findOutRelations",findOutRelations)
    apiUseTime("findInRelations",findInRelations)
    apiUseTime("findInRelationsBetween",findInRelationsBetween)
    apiUseTime("findOutRelationsBetween",findOutRelationsBetween)

    nodeStore.close()
  }
}
