package org.pandadb.FacadeTest

import org.grapheco.pandadb.GraphDatabaseBuilder
import org.grapheco.pandadb.facade.IndexedNodeFilter
import org.grapheco.lynx.types.structural._
import org.grapheco.lynx.types._
import org.grapheco.lynx.types.property.LynxString
import org.grapheco.lynx.types.time.LynxDate
import org.grapheco.pandadb.facade._
import org.grapheco.pandadb.facade.GraphFacade
import org.grapheco.pandadb.store.index.ESClientAPI
import org.grapheco.pandadb.store.meta.Statistics
import org.grapheco.pandadb.store.node.NodeStoreAPI
import org.grapheco.pandadb.store.relationship.RelationshipStoreAPI
import org.grapheco.pandadb.store.storage.RocksDBStorage
import org.grapheco.pandadb.store.meta.DBNameMap
import org.junit.{BeforeClass, Test}

import java.time.LocalDate

object GraphFacadeIndexTest{
  var db: GraphFacade = _
  var dbPath = "/data/renhao/ldbc100/ldbc100.db"

  @BeforeClass
  def onStart(): Unit = {
    db = GraphDatabaseBuilder.newEmbeddedDatabase(dbPath)
  }
}

class GraphFacadeIndexTest {

  @Test
  def test(): Unit ={
    //29sec
    GraphFacadeIndexTest.db.cypher("match (n:comment) where n.id=626388287057302 return n").show()
  }
  @Test
  def testNodeIndex(): Unit ={
    //985ms
    val labels = Array("comment").map(x => new LynxNodeLabel(x))
    val map_properties = Map(LynxPropertyKey("locationIP") -> LynxString("199.103.123.8"))
    val nodeIndexFilter = IndexedNodeFilter(labels.toSeq, map_properties)
    GraphFacadeIndexTest.db.nodes(nodeIndexFilter).foreach(println)
  }
  @Test
  def testRelationIndex(): Unit ={
    //933ms
    val relaType = LynxRelationshipType("hascreator")
    val d = LocalDate.of(2011,8,30)
    val map_properties = Map(LynxPropertyKey("creationDate") -> LynxDate(d))

    val indexRelationFilter = new IndexedRelationshipFilter(relaType,map_properties)
    GraphFacadeIndexTest.db.relationships(indexRelationFilter).foreach(println)
  }
}
