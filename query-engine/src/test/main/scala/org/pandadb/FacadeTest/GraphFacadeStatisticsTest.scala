package org.pandadb.FacadeTest

import org.grapheco.lynx.types.property.LynxInteger
import org.grapheco.lynx.types.structural.{LynxId, LynxNodeLabel}
import org.grapheco.pandadb.GraphDatabaseBuilder
import org.grapheco.pandadb.graph.LynxNodeId
import org.grapheco.pandadb.store.meta.{DBNameMap, Statistics}
import org.grapheco.pandadb.store.node.NodeStoreAPI
import org.grapheco.pandadb.store.relationship.RelationshipStoreAPI
import org.grapheco.pandadb.store.storage.RocksDBStorage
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
    graphDB.setNodesLabels(Iterator(LynxNodeId(219791209300010L)),Array("star"))
    val statistics = graphDB.getStatistics
    Assert.assertEquals(1,statistics.getNodeLabelCountByName("star"))
  }

}
