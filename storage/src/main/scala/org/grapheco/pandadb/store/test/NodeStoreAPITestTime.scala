package org.grapheco.pandadb.store.test

import org.grapheco.pandadb.serializer.{BaseSerializer, NodeSerializer}
import org.grapheco.pandadb.store.blob.BlobStoreAPI
import org.grapheco.pandadb.store.meta.{DBNameMap, StatisticsStoreAPI}
import org.grapheco.pandadb.store.node.{NodeIdMapStore, NodeStoreAPI, StoredNodeWithProperty}
import org.grapheco.pandadb.store.relationship.RelationshipStoreAPI
import org.grapheco.pandadb.store.storage.{KeyValueDB, RocksDBStorage}
import org.junit.Assert

object NodeStoreAPITestTime {

  private var nodeMetaDB: KeyValueDB = _
  private var relationMetaDB: KeyValueDB = _

  private var nodeStore: NodeStoreAPI = _
  private var relationshipStore: RelationshipStoreAPI = _

  private var blobStoreDB: KeyValueDB = _
  private var blobStoreAPI: BlobStoreAPI = _

  private var statisticsDB: KeyValueDB = _
  private var statisticsStrore: StatisticsStoreAPI = _

  private var nodeIdMapDB: KeyValueDB = _
  private var nodeIdMapStore: NodeIdMapStore  = _

  private def initDB(dbPath:String): Unit ={
    nodeMetaDB = RocksDBStorage.getDB(s"${dbPath}/${DBNameMap.nodeMetaDB}")
    relationMetaDB = RocksDBStorage.getDB(s"${dbPath}/${DBNameMap.relationMetaDB}")
    blobStoreDB = RocksDBStorage.getDB(s"${dbPath}/${DBNameMap.unstructuredDB}")
    statisticsDB = RocksDBStorage.getDB(s"$dbPath/${DBNameMap.statisticsDB}")

    nodeIdMapStore = new NodeIdMapStore(s"$dbPath/nodeIdMapDB/")
    blobStoreAPI = new BlobStoreAPI(blobStoreDB)
    nodeStore = new NodeStoreAPI(s"${dbPath}/${DBNameMap.nodeDB}", "default",
      s"${dbPath}/${DBNameMap.nodeLabelDB}", "default", nodeMetaDB, blobStoreAPI)
    relationshipStore = new RelationshipStoreAPI(s"${dbPath}/${DBNameMap.relationDB}", "default",
      s"${dbPath}/${DBNameMap.inRelationDB}", "default", s"${dbPath}/${DBNameMap.outRelationDB}", "default",
      s"${dbPath}/${DBNameMap.relationLabelDB}", "default", relationMetaDB, blobStoreAPI)

    statisticsStrore = new StatisticsStoreAPI(statisticsDB, nodeStore, relationshipStore)
    statisticsStrore.init()
  }
  private def close(): Unit ={
    nodeStore.close()
    relationshipStore.close()
    blobStoreAPI.close()
    statisticsStrore.close()
    nodeIdMapStore.close()
  }
  var startTime = 0L
  var endTime = 0L
  var useTime = 0.0

  def apiUseTime(apiName:String,f: => Unit): Unit ={
    startTime = System.currentTimeMillis
    f
    endTime = System.currentTimeMillis
    useTime = (endTime - startTime) / 1000.0
    println(apiName+"use time:"+useTime)
  }

  def countNodes(): Unit ={

    println("Nucleotide"+nodeStore.getNodesByLabel(5).count(p=>true))
    println("PubMed"+nodeStore.getNodesByLabel(1).count(p=>true))
    println("BioSample"+nodeStore.getNodesByLabel(2).count(p=>true))
    println("Taxonomy"+nodeStore.getNodesByLabel(3).count(p=>true))
    println("BioProject"+nodeStore.getNodesByLabel(4).count(p=>true))
    println(nodeStore.nodesCount)
  }
  def allLabels(): Unit ={

    val labels = nodeStore.allLabels()
    labels.foreach(x=>{
      println(x)
      println(nodeStore.getLabelId(x).get)
    })
    Assert.assertTrue(labels.contains("comment"))
  }
  def allLabelIds(): Unit ={
    val labelIds = nodeStore.allLabelIds()
    labelIds.foreach(x=>{
      println(x)
      println(nodeStore.getLabelName(x).get)
    })
    Assert.assertTrue(labelIds.contains(3))
  }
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
    PropertyKeyIds.foreach(x=>{
      println(x)
      println(nodeStore.getPropertyKeyName(x))
    })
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
    val props2Bytes: Map[Int, Array[Byte]] = props2.map(kv=>(kv._1, BaseSerializer.encodeAny(kv._2)))
    nodeStore.addNode(new StoredNodeWithProperty(2l, labelIds2, props2Bytes))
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
  def NodeCount(): Unit ={
    Assert.assertEquals(nodeStore.nodesCount,83298514)
  }

  def main(args: Array[String]): Unit = {
    val dbPath = "/data/renhao/bio/bio_100.db"
    initDB(dbPath)
    //
    //    println("_______________________________________________________________________________________________")
    //    println("Count each Property")
    //    println(statisticsStrore.getNodePropCountById)
    //    println(statisticsStrore.getNodePropCountById.map(x=>(nodeStore.getPropertyKeyName(x._1).get, x._2)))
    //    println(statisticsStrore.getRelPropCountById)
    //    println("_______________________________________________________________________________________________")
    ////    statisticsStrore.increaseNodePropCountById(nodeStore.getPropertyKeyId("fasta_seq").get, 10000000000L)
    //
    //    println("Count each label and relType")
    //    println(statisticsStrore.getNodeLabelCountMap.map(x=>(nodeStore.getLabelName(x._1).get,x._2)))
    //    println(statisticsStrore.getRelationTypeCountMap.map(x=>(relationshipStore.getRelationTypeName(x._1).get,x._2)))
    //
    //    println(statisticsStrore.nodeCount)
    //    println(statisticsStrore.relationCount)

    //    statisticsStrore.flush()
    //
    //    apiUseTime("countNodes",countNodes)
//        apiUseTime("allLabels",allLabels())
//        apiUseTime("allLabelIds",allLabelIds())
    //    apiUseTime("getLabelIds",getLabelIds)
    //    apiUseTime("addLabel",addLabel)
    //
    //    apiUseTime("allPropertyKeys",allPropertyKeys)
//        apiUseTime("allPropertyKeyIds",allPropertyKeyIds)
//    relationshipStore.allRelationTypes().foreach(r=>{
//      println(r)
//      println(relationshipStore.getPropertyKeyId(r))
//    })
//    relationshipStore.allPropertyKeyIds().foreach(r=>{
//      println(r)
//      println(relationshipStore.getPropertyKeyName(r))
//    })
//    statisticsStrore.init()
    println(statisticsStrore.blobCount)
    //    apiUseTime("getPropertyKeyName",getPropertyKeyName)
    //    apiUseTime("getPropertyKeyId",getPropertyKeyId)
    //    apiUseTime("addPropertyKey",addPropertyKey)
    //    apiUseTime("getNodeById",getNodeById)
    //    apiUseTime("getNodeById1",getNodeById1)
    //    apiUseTime("getNodeLabelsById",getNodeLabelsById)
    //    apiUseTime("hasLabels",hasLabels)
    //
    //    apiUseTime("nodeAddLabel",nodeAddLabel)
    //    apiUseTime("nodeRemoveLabel",nodeRemoveLabel)
    //    apiUseTime("nodeSetProperty",nodeSetProperty)
    //    apiUseTime("nodeRemoveProperty",nodeRemoveProperty)
    //    apiUseTime("addNode",addNode)
    //    apiUseTime("deleteNode",deleteNode)
    //    apiUseTime("deleteNodes",deleteNodes)
    //    apiUseTime("NodeCount",NodeCount)


    //    allLabels()
//    relationshipStore.allRelationTypes().foreach(println)
    close()
  }
}
