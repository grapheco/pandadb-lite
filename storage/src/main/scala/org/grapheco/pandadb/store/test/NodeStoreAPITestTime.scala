package org.grapheco.pandadb.store.test

import org.grapheco.pandadb.serializer.NodeSerializer
import org.grapheco.pandadb.store.meta.DBNameMap
import org.grapheco.pandadb.store.node.{NodeStoreAPI, StoredNodeWithProperty}
import org.grapheco.pandadb.store.relationship.RelationshipStoreAPI
import org.grapheco.pandadb.store.storage.{KeyValueDB, RocksDBStorage}
import org.junit.Assert

object NodeStoreAPITestTime {

  private var nodeMetaDB: KeyValueDB = _
  private var relationMetaDB: KeyValueDB = _

  private var nodeStore: NodeStoreAPI = _
  private var relationshipStore: RelationshipStoreAPI = _

  private def initDB(dbPath:String): Unit ={
    nodeMetaDB = RocksDBStorage.getDB(s"${dbPath}/${DBNameMap.nodeMetaDB}")
    relationMetaDB = RocksDBStorage.getDB(s"${dbPath}/${DBNameMap.relationMetaDB}")

    nodeStore = new NodeStoreAPI(s"${dbPath}/${DBNameMap.nodeDB}", "default",
      s"${dbPath}/${DBNameMap.nodeLabelDB}", "default", nodeMetaDB)
    relationshipStore = new RelationshipStoreAPI(s"${dbPath}/${DBNameMap.relationDB}", "default",
      s"${dbPath}/${DBNameMap.inRelationDB}", "default", s"${dbPath}/${DBNameMap.outRelationDB}", "default",
      s"${dbPath}/${DBNameMap.relationLabelDB}", "default", relationMetaDB)
  }
  var startTime = 0L
  var endTime = 0L
  var useTime = 0.0

  def apiUseTime(apiName:String,f: => Unit): Unit ={
    /** 获取当前系统时间 */
    startTime = System.currentTimeMillis
    f
    /** 获取当前的系统时间，与初始时间相减就是程序运行的毫秒数，除以1000就是秒数 */
    endTime = System.currentTimeMillis
    useTime = (endTime - startTime) / 1000.0
    println(apiName+"use time:"+useTime)
  }

  def countNodes(): Unit ={
    println(nodeStore.nodesCount)
  }
  def allLabels(): Unit ={

    val labels = nodeStore.allLabels()
    labels.foreach(x=>{
      println(x)
      println(nodeStore.getLabelId(x).get)
    })
    Assert.assertTrue(labels.contains("comment"))
    //    Assert.assertArrayEquals(labels,Array("","","","",""))
    //    Assert.assertTrue(labels.(Array("comment","tagclass","post","organisation","forum","tag","place","person")))
  }
  def allLabelIds(): Unit ={
    val labelIds = nodeStore.allLabelIds()
    labelIds.foreach(x=>{
      println(x)
      println(nodeStore.getLabelName(x).get)
    })
    Assert.assertTrue(labelIds.contains(3))
  }
//  def getLabelName(): Unit ={
//    val lableName = nodeStore.getLabelName(3).get
//    Assert.assertEquals(lableName,"pers")
//  }
//  def getLabelId(): Unit ={
//    val labelId = nodeStore.getLabelId("pers").get
//    Assert.assertEquals(labelId,3)
//  }
  def getLabelIds(): Unit ={
    val labelIds = nodeStore.getLabelIds(Set("organisation","person","tag"))
    println(labelIds.mkString(","))
    Assert.assertArrayEquals(labelIds.toArray,Array(4,3,2))
  }
  def addLabel(): Unit ={
    val labelId = nodeStore.addLabel("labelTest")
    Assert.assertEquals(nodeStore.getLabelId("labelTest").get,labelId)
  }

  def allPropertyKeys(): Unit ={
    val PropertyKeys = nodeStore.allPropertyKeys()
    Assert.assertTrue(PropertyKeys.contains("languages"))
  }
  def allPropertyKeyIds(): Unit ={
    val PropertyKeyIds = nodeStore.allPropertyKeyIds()
    Assert.assertTrue(PropertyKeyIds.contains(2))
  }
  def getPropertyKeyName: Unit ={

    val PropertyName = nodeStore.getPropertyKeyName(3).get
    Assert.assertEquals(PropertyName,"url")
  }
  def getPropertyKeyId: Unit ={
    val PropertyKeyId = nodeStore.getPropertyKeyId("url")
    Assert.assertEquals(PropertyKeyId.get,3)
  }
  def addPropertyKey: Unit ={
    val addPropertyKeyId = nodeStore.addPropertyKey("keyTest")
    Assert.assertEquals(nodeStore.getPropertyKeyName(addPropertyKeyId).get,"keyTest")
  }
  def getNodeById(): Unit ={

    val node = nodeStore.getNodeById(413194139622176L)
    Assert.assertEquals(node.get.id,413194139622176L)
  }
  def getNodeById1: Unit ={
    val node = nodeStore.getNodeById(413194139622176L,3)
    Assert.assertEquals(node.get.labelIds(0),3)
  }
  def getNodeLabelsById(): Unit ={
    val nodeLabels = nodeStore.getNodeLabelsById(413194139622176L)
    Assert.assertArrayEquals(nodeLabels,Array(3))
  }
  def hasLabels(): Unit ={
    val haslabel = nodeStore.hasLabel(413194139622176L,4)
    Assert.assertEquals(haslabel,false)
  }

  def nodeAddLabel(): Unit ={
    nodeStore.nodeAddLabel(413194139622176L,4)
    Assert.assertEquals(nodeStore.hasLabel(413194139622176L,4),true)
  }
  def nodeRemoveLabel: Unit ={
    nodeStore.nodeRemoveLabel(413194139622176L,4)
    Assert.assertEquals(nodeStore.hasLabel(413194139622176L,4),false)
  }
  def nodeSetProperty(): Unit ={
    nodeStore.nodeSetProperty(413194139622176L,3,"test")
    Assert.assertEquals(nodeStore.getNodeById(413194139622176L).get.properties.get(3).get,"test")
  }
  def nodeRemoveProperty(): Unit ={
    nodeStore.nodeRemoveProperty(413194139622176L,3)
    Assert.assertEquals(nodeStore.getNodeById(413194139622176L).get.properties.keys.toArray.contains(3),false)
  }
  def addNode(): Unit ={
    val labelIds2: Array[Int] = Array(2)
    val props2: Map[Int, Any] = Map(2 -> "Airzihao", 3 -> 1994.11, 4 -> "cnic")
    val node2InBytes: Array[Byte] = NodeSerializer.encodeNodeWithProperties(2l, labelIds2, props2)
    nodeStore.addNode(new StoredNodeWithProperty(2l, labelIds2, node2InBytes))
    Assert.assertEquals(nodeStore.getNodeById(2L).get.id,2L)
  }
  def deleteNode(): Unit ={
    nodeStore.deleteNode(2L)
    Assert.assertEquals(nodeStore.getNodeById(2L),None)
  }
  def deleteNodes(): Unit ={
//    TypeManager.
    nodeStore.deleteNodes(Array(300000000000019L,300000000000065L).toIterator)
    Assert.assertEquals(nodeStore.getNodeById(300000000000019L),None)
    Assert.assertEquals(nodeStore.getNodeById(300000000000065L),None)
  }
//  def NodeCount(): Unit ={
//    Assert.assertEquals(nodeStore.nodesCount,83298514)
//  }

  def main(args: Array[String]): Unit = {
    initDB("/data/renhao/ldbc30DB/ldbc30DB.db")
    apiUseTime("countNodes",countNodes)
    apiUseTime("allLabels",allLabels())
    apiUseTime("allLabelIds",allLabelIds())
//    apiUseTime("getLabelName",getLabelName())
//    apiUseTime("getLabelId",getLabelId())
    apiUseTime("getLabelIds",getLabelIds)
    apiUseTime("addLabel",addLabel)

    apiUseTime("allPropertyKeys",allPropertyKeys)
    apiUseTime("allPropertyKeyIds",allPropertyKeyIds)
    apiUseTime("getPropertyKeyName",getPropertyKeyName)
    apiUseTime("getPropertyKeyId",getPropertyKeyId)
    apiUseTime("addPropertyKey",addPropertyKey)
    apiUseTime("getNodeById",getNodeById)
    apiUseTime("getNodeById1",getNodeById1)
    apiUseTime("getNodeLabelsById",getNodeLabelsById)
    apiUseTime("hasLabels",hasLabels)

    apiUseTime("nodeAddLabel",nodeAddLabel)
    apiUseTime("nodeRemoveLabel",nodeRemoveLabel)
    apiUseTime("nodeSetProperty",nodeSetProperty)
    apiUseTime("nodeRemoveProperty",nodeRemoveProperty)
    apiUseTime("addNode",addNode)
    apiUseTime("deleteNode",deleteNode)
    apiUseTime("deleteNodes",deleteNodes)
//    apiUseTime("NodeCount",NodeCount)
    nodeStore.close()
  }
}
