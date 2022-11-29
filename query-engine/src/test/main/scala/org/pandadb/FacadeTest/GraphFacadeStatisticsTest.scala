package org.pandadb.FacadeTest

import org.grapheco.pandadb.GraphDatabaseBuilder
import org.grapheco.pandadb.facade.GraphFacade
import org.grapheco.pandadb.graph.LynxNodeId
import org.grapheco.pandadb.store.meta.Statistics
import org.junit.{After, Assert, Test}

class GraphFacadeStatisticsTest {

  //change to your data-path
  val _dbPath = "D:/database/pandadb/testImporter/test.db"

  val graphDB: GraphFacade = GraphDatabaseBuilder.newEmbeddedDatabase(_dbPath)
  val statistics: Statistics = graphDB.getStatistics

  @After
  def clean(): Unit = {
    graphDB.close()
  }

  @Test
  def setNodesLabels: Unit = {
    graphDB.setNodesLabels(Iterator(LynxNodeId(219791209300010L)), Array("star"))
    Assert.assertEquals(1, statistics.getNodeLabelCountByName("star").get)
  }

  @Test
  def setRelationshipsType: Unit = {
    graphDB.setRelationshipsType(Iterator(LynxNodeId(1961)), "hasForward")
    Assert.assertEquals(1, statistics.getRelationTypeCountByName("hasForward").get)
  }

  @Test
  def removeNodeLabels(): Unit = {
    graphDB.removeNodesLabels(Iterator(LynxNodeId(219791209300010L)), Array("star"))
    Assert.assertEquals(0, statistics.getNodeLabelCountByName("star").get)
  }

  @Test
  def removeRelationshipsType(): Unit = {
    graphDB.removeRelationshipType(Iterator(LynxNodeId(1961)), "hasForward")
    Assert.assertEquals(0, statistics.getRelationTypeCountByName("hasForward").get)
  }
}
