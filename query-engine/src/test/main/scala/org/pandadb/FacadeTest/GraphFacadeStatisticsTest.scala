package org.pandadb.FacadeTest

import org.apache.commons.io.FileUtils
import org.grapheco.lynx.types.property.LynxInteger
import org.grapheco.pandadb.{GraphDataBaseService, GraphDataBaseBuilder, GraphDataBaseServiceImpl}
import org.grapheco.pandadb.facade.GraphFacade
import org.grapheco.pandadb.graph.LynxNodeId
import org.grapheco.pandadb.test.TestUtils
import org.junit.{AfterClass, Assert, BeforeClass, Test}
import org.pandadb.FacadeTest.GraphFacadeStatisticsTest.{db, nodeId, relationId, statistics}
import org.grapheco.lynx.runner.Statistics
import org.grapheco.lynx.types.structural.{LynxNodeLabel, LynxRelationshipType}
import org.grapheco.pandadb.store.meta.StatisticsStoreAPI

import java.io.File


object GraphFacadeStatisticsTest {
  val _dbPath = s"${TestUtils.getModuleRootPath}/testOutput"

  val db: GraphDataBaseService = GraphDataBaseBuilder.newEmbeddedDatabase(_dbPath)
  val statistics: StatisticsStoreAPI = db.asInstanceOf[GraphDataBaseServiceImpl].statisticsStoreAPI

  var nodeId:Long = _
  var relationId:Long = _
  @BeforeClass
  def onStart(): Unit = {
    db.cypherTransactionally("create (n:comment)-[:hasCreator]->(b:person{name:'Bob'})")
    nodeId = db.cypherTransactionally("Match(n:comment) return id(n) limit 1").records().next().get("id(n)").get.value.asInstanceOf[Long]
    relationId = db.cypherTransactionally("Match(n:comment)-[r]->(m:person) return id(r) limit 1").records().next().get("id(r)").get.asInstanceOf[LynxInteger].value
  }

  @AfterClass
  def onClose(): Unit = {
    db.close()
    val file = new File(_dbPath)
    if (file.exists()) FileUtils.deleteDirectory(file)
  }
}

class GraphFacadeStatisticsTest {

//  @Test
//  def test1(): Unit = {
//    db.setNodesLabels(Iterator(LynxNodeId(nodeId)), Array("star"))
//    Assert.assertEquals(1, statistics.numNodeByLabel(LynxNodeLabel("star")))
//
//    db.removeNodesLabels(Iterator(LynxNodeId(nodeId)), Array("star"))
//    Assert.assertEquals(0, statistics.numNodeByLabel(LynxNodeLabel("star")))
//  }
//
//  @Test
//  def test2(): Unit = {
//    db.setRelationshipsType(Iterator(LynxNodeId(relationId)), "hasForward")
//    Assert.assertEquals(1, statistics.numRelationshipByType(LynxRelationshipType("hasForward")))
//
//    db.removeRelationshipType(Iterator(LynxNodeId(relationId)), "hasForward")
//    Assert.assertEquals(0, statistics.numRelationshipByType(LynxRelationshipType("hasForward")))
//  }
}
