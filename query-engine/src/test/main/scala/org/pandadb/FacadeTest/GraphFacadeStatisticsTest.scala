//package org.pandadb.FacadeTest
//
//import org.grapheco.lynx.types.structural.{LynxNodeLabel, LynxRelationshipType}
//import org.grapheco.pandadb.GraphDatabaseBuilder
//import org.grapheco.pandadb.graph.LynxNodeId
//import org.junit.{After, Assert, Test}
//
//class GraphFacadeStatisticsTest {
//  val _dbPath = "/Users/airzihao/Desktop/testImporter/test.db"
//
//  val graphDB = GraphDatabaseBuilder.newEmbeddedDatabase(_dbPath)
//
///*
// todo: @ty.
//  Do not use an existing db. You could init a new db, manually insert a node in the @BeforeClass function.
//  Then, execute the test cases on the db.
//  */
//  @After
//  def clean(): Unit = {
//    graphDB.close()
//  }
//
//  @Test
//  def setNodesLabels: Unit = {
//    graphDB.setNodesLabels(Iterator(LynxNodeId(219791209300010L)), Array("star"))
//    val statistics = graphDB.getStatistics
//    Assert.assertEquals(1, statistics.getNodeLabelCountByName("star"))
//  }
//
//  @Test
//  def setRelationshipsType: Unit = {
//    graphDB.setRelationshipsType(Iterator(LynxNodeId(1961)), LynxRelationshipType("hasForward"))
//    val statistics = graphDB.getStatistics
//    Assert.assertEquals(1, statistics.getRelationTypeCountByName("hasForward"))
//  }
//
//  @Test
//  def removeNodeLabels(): Unit = {
//    graphDB.removeNodesLabels(Iterator(LynxNodeId(219791209300010L)), Array("star").map(LynxNodeLabel))
//    var statistics = graphDB.getStatistics
//    Assert.assertEquals(0, statistics.getNodeLabelCountByName("star"))
//  }
//
//  @Test
//  def removeRelationshipsType(): Unit = {
//    graphDB.removeRelationshipsType(Iterator(LynxNodeId(1961)), LynxRelationshipType("hasForward"))
//    val statistics = graphDB.getStatistics
//    Assert.assertEquals(0, statistics.getRelationTypeCountByName("hasForward"))
//  }
//}
