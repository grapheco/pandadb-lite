package org.pandadb.FacadeTest

import org.apache.commons.io.FileUtils
import org.grapheco.lynx.types.property.LynxInteger
import org.grapheco.pandadb.GraphDatabaseBuilder
import org.grapheco.pandadb.facade.GraphFacade
import org.grapheco.pandadb.graph.LynxNodeId
import org.grapheco.pandadb.store.meta.StatisticsStoreAPI
import org.grapheco.pandadb.test.TestUtils
import org.junit.{AfterClass, Assert, BeforeClass, Test}
import org.pandadb.FacadeTest.GraphFacadeStatisticsTest.{db, nodeId, relationId, statistics}
import org.grapheco.lynx.runner.Statistics
import org.grapheco.lynx.types.structural.{LynxNodeLabel,LynxRelationshipType}

import java.io.File


object GraphFacadeStatisticsTest {
  val _dbPath = s"${TestUtils.getModuleRootPath}/testOutput"

  val db: GraphFacade = GraphDatabaseBuilder.newEmbeddedDatabase(_dbPath)
  val statistics: Statistics = db.statistics

  var nodeId:Long = _
  var relationId:Long = _
  @BeforeClass
  def onStart(): Unit = {
    db.cypher("create (n:comment)-[:hasCreator]->(b:person{name:'Bob'})")
    nodeId = db.cypher("Match(n:comment) return id(n) limit 1").records().next().get("id(n)").get.value.asInstanceOf[Long]
    relationId = db.cypher("Match(n:comment)-[r]->(m:person) return id(r) limit 1").records().next().get("id(r)").get.asInstanceOf[LynxInteger].value
  }

  @AfterClass
  def onClose(): Unit = {
    db.close()
    val file = new File(_dbPath)
    if (file.exists()) FileUtils.deleteDirectory(file)
  }
}

class GraphFacadeStatisticsTest {

  @Test
  def test1(): Unit = {
    db.setNodesLabels(Iterator(LynxNodeId(nodeId)), Array("star"))
    Assert.assertEquals(1, statistics.getNodeLabelCountByName("star").get)

    db.removeNodesLabels(Iterator(LynxNodeId(nodeId)), Array("star"))
    Assert.assertEquals(0, statistics.getNodeLabelCountByName("star").get)
  }

  @Test
  def test2(): Unit = {
    db.setRelationshipsType(Iterator(LynxNodeId(relationId)), "hasForward")
    Assert.assertEquals(1, statistics.getRelationTypeCountByName("hasForward").get)
  }

  @Test
  def test3():Unit = {
    val nodeCount = db.cypher("Match (n) Return count(n) as count").records().next().get("count").get.asInstanceOf[LynxInteger].value
    Assert.assertEquals(2, nodeCount)
    val personCount = db.cypher("Match (n:person) Return count(n) as count").records().next().get("count").get.asInstanceOf[LynxInteger].value
    Assert.assertEquals(1, personCount)
    val relationCount = db.cypher("Match ()-[r]->() Return count(r) as count").records().next().get("count").get.asInstanceOf[LynxInteger].value
    Assert.assertEquals(1, relationCount)
    val hasForwardRelationCount = db.cypher("Match ()-[r:hasForward]->() Return count(r) as count").records().next().get("count").get.asInstanceOf[LynxInteger].value
    Assert.assertEquals(1, hasForwardRelationCount)
    val bobNodeCount = db.cypher("Match (n:person) Where n.name = 'Bob' Return count(n) as count").records().next().get("count").get.asInstanceOf[LynxInteger].value
    Assert.assertEquals(1,bobNodeCount)
  }
}
