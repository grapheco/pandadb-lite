package org.pandadb.FacadeTest

import org.apache.commons.io.FileUtils
import org.grapheco.lynx.{LynxRecord, LynxResult}
import org.grapheco.lynx.types.property.LynxInteger
import org.grapheco.pandadb.GraphDataBaseBuilder
import org.grapheco.pandadb.facade.{GraphDataBaseService, GraphFacade, PandaTransactionImpl}
import org.grapheco.pandadb.test.TestUtils
import org.junit.{AfterClass, Assert, BeforeClass, Test}
import org.grapheco.pandadb.store.meta.StatisticsStoreAPI

import java.io.File


object GraphFacadeStatisticsTest {
  val _dbPath = s"${TestUtils.getModuleRootPath}/testOutput"

  val db: GraphDataBaseService = GraphDataBaseBuilder.newEmbeddedDatabase(_dbPath)
  val statistics: StatisticsStoreAPI = db.asInstanceOf[GraphFacade].statisticsStoreAPI

  var nodeId:Long = _
  var relationId:Long = _

  def getRecords(lynxResult: LynxResult): Iterator[LynxRecord] = lynxResult.records()

  @BeforeClass
  def onStart(): Unit = {
    db.executeQuery("create (n:comment)-[:hasCreator]->(b:person{name:'Bob'})")
    nodeId = db.executeQuery[Iterator[LynxRecord]]("Match(n:comment) return id(n) limit 1", getRecords).next().get("id(n)").get.value.asInstanceOf[Long]
    relationId = db.executeQuery[Iterator[LynxRecord]]("Match(n:comment)-[r]->(m:person) return id(r) limit 1", getRecords).next().get("id(r)").get.asInstanceOf[LynxInteger].value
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
