package org.pandadb.FacadeTest

import org.grapheco.lynx.types.structural.{LynxNodeLabel, LynxRelationshipType}
import org.grapheco.pandadb.GraphDatabaseBuilder
import org.grapheco.pandadb.graph.LynxNodeId
import org.junit.{After, Assert, Test}

class GraphFacadeStatisticsTest {
  val _dbPath = "D:/database/pandadb/testImporter/test.db"

  val graphDB = GraphDatabaseBuilder.newEmbeddedDatabase(_dbPath)

  @After
  def clean(): Unit = {
    graphDB.close()
  }

  @Test
  def setNodesLabels: Unit = {
    graphDB.setNodesLabels(Iterator(LynxNodeId(219791209300010L)), Array("star").map(LynxNodeLabel))
    val statistics = graphDB.getStatistics
    Assert.assertEquals(1, statistics.getNodeLabelCountByName("star").get)
  }

  @Test
  def setRelationshipsType: Unit = {
    graphDB.setRelationshipsType(Iterator(LynxNodeId(1961)), LynxRelationshipType("hasForward"))
    val statistics = graphDB.getStatistics
    Assert.assertEquals(1, statistics.getRelationTypeCountByName("hasForward").get)
  }

  @Test
  def removeNodeLabels(): Unit = {
    val nodes = graphDB.removeNodesLabels(Iterator(LynxNodeId(219791209300010L)), Array("star").map(LynxNodeLabel))
    nodes.foreach(println)
    var statistics = graphDB.getStatistics
    Assert.assertEquals(0, statistics.getNodeLabelCountByName("star").get)
  }

  @Test
  def removeRelationshipsType(): Unit = {
    graphDB.removeRelationshipsType(Iterator(LynxNodeId(1961)), LynxRelationshipType("hasForward"))
    val statistics = graphDB.getStatistics
    Assert.assertEquals(0, statistics.getRelationTypeCountByName("hasForward").get)
  }
}
