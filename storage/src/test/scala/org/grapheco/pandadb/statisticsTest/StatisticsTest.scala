//package org.grapheco.pandadb.statisticsTest
//
//import org.grapheco.pandadb.store.meta.{DBNameMap, Statistics}
//import org.grapheco.pandadb.store.node.NodeStoreAPI
//import org.grapheco.pandadb.store.relationship.RelationshipStoreAPI
//import org.grapheco.pandadb.store.storage.RocksDBStorage
//import org.junit.{After, Assert, Before, Test}
//
//class StatisticsTest {
//  /*
//  todo:@ty
//    Do not use absolute path, pls.
//    Do not use var, if it is possible.
//   */
//  val _dbPath = "D:/database/pandadb/testImporter/test.db"
//
//
//  var nodeStore: NodeStoreAPI = _
//  var relationshipStore: RelationshipStoreAPI = _
//  var statistics: Statistics = _
//
//  @After
//  def clean(): Unit = {
//    nodeStore.close()
//    relationshipStore.close()
//    statistics.close()
//  }
//
//  @Test
//  def test: Unit = {
//
//    val nodeMetaDB = RocksDBStorage.getDB(s"${_dbPath}/${DBNameMap.nodeMetaDB}")
//    nodeStore = new NodeStoreAPI(s"${_dbPath}/${DBNameMap.nodeDB}", "default",
//      s"${_dbPath}/${DBNameMap.nodeLabelDB}", "default", nodeMetaDB)
//    val relationMetaDB = RocksDBStorage.getDB(s"${_dbPath}/${DBNameMap.relationMetaDB}")
//    relationshipStore = new RelationshipStoreAPI(s"${_dbPath}/${DBNameMap.relationDB}", "default",
//      s"${_dbPath}/${DBNameMap.inRelationDB}", "default", s"${_dbPath}/${DBNameMap.outRelationDB}", "default",
//      s"${_dbPath}/${DBNameMap.relationLabelDB}", "default", relationMetaDB)
//    val statisticsDB = RocksDBStorage.getDB(s"${_dbPath}/${DBNameMap.statisticsDB}")
//    statistics = new Statistics(statisticsDB, nodeStore, relationshipStore)
//    statistics.init()
//
//    Assert.assertEquals(statistics.nodeCount,nodeStore.allNodes().size)
//    Assert.assertEquals(statistics.relationCount,relationshipStore.allRelations().size)
//    val labelId = nodeStore.getLabelId("comment").get
//    Assert.assertEquals(statistics.getNodeLabelCount(labelId).get, nodeStore.getNodeIdsByLabel(labelId).size)
//    Assert.assertEquals(statistics.getNodeLabelCountByName("comment").get,nodeStore.getNodeIdsByLabel(labelId).size)
//
//    val rTypeId = relationshipStore.getRelationTypeId("hasCreator").get
//    Assert.assertEquals(statistics.getRelationTypeCount(rTypeId).get, relationshipStore.getRelationIdsByRelationType(rTypeId).size)
//    Assert.assertEquals(statistics.getRelationTypeCountByName("hasCreator").get,relationshipStore.getRelationIdsByRelationType(rTypeId).size)
//  }
//
//}
