package org.pandadb.FacadeTest

import org.grapheco.lynx.runner.{NodeFilter, RelationshipFilter}
import org.grapheco.pandadb.{GraphDatabaseBuilder, PandaInstanceContext}
import org.grapheco.lynx.types.structural._
import org.grapheco.lynx.types.property.LynxString
import org.grapheco.lynx.types.time.LynxDate
import org.grapheco.pandadb.facade.GraphFacade
import org.grapheco.pandadb.util.TimeUtil
import org.junit.{After, BeforeClass, Test}

import java.time.LocalDate

object GraphFacadeESIndexTest{
  var db: GraphFacade = _
  var dbPath = "/home/renhao/bio/bio.db"
  @BeforeClass
  def onStart(): Unit = {
    PandaInstanceContext.setMinioEndPoint("http://10.0.82.143:9001,http://10.0.82.145:9001,http://10.0.82.146:9001,http://10.0.82.147:9001,http://10.0.82.148:9001")
    PandaInstanceContext.setMinioAccessKey("myminioadmin")
    PandaInstanceContext.setMinioSecretKey("myminioadmin")
    PandaInstanceContext.setMinioBucketName("bio-blob")
    db = GraphDatabaseBuilder.newEmbeddedDatabase(dbPath)
  }
}

class GraphFacadeESIndexTest {

  @Test
  def test(): Unit ={
    GraphFacadeESIndexTest.db.cypher(
      """
        |match  (n) return count(n.fasta_seq)
        |""".stripMargin).show(1000)

  }
  @Test
  def indexingTest(): Unit = {
    GraphFacadeESIndexTest.db.cypher("create index on :person(firstName)")
    GraphFacadeESIndexTest.db.cypher("create index on :tag(name)")
    GraphFacadeESIndexTest.db.cypher("create index on :person(gender)")
  }

  @Test
  def dropIndex(): Unit ={
    GraphFacadeESIndexTest.db.cypher("drop index on :person(firstName)")
    GraphFacadeESIndexTest.db.cypher("drop index on :tag(name)")
    GraphFacadeESIndexTest.db.cypher("drop index on :person(gender)")
  }

  @Test
  def exactlyIndexPerformingTest(): Unit = {
    TimeUtil.enableTiming = true
    TimeUtil.timing("timing match without index", GraphFacadeESIndexTest.db.cypher("match (n: person{gender: 'male'}) return count(n)").show())
    GraphFacadeESIndexTest.db.cypher("drop index on :person(gender)")
    GraphFacadeESIndexTest.db.cypher("create index on :person(gender)")
    TimeUtil.timing("timing match with index", GraphFacadeESIndexTest.db.cypher("match (n: person{gender: 'male'}) return count(n)").show())
    TimeUtil.timing("timing match with index", GraphFacadeESIndexTest.db.cypher("match (n: person{gender: 'male'}) return count(n)").show())
  }

  @Test
  def testNodeIndex(): Unit ={
    //985ms
    val labels = Array("comment").map(x => new LynxNodeLabel(x))
    val map_properties = Map(LynxPropertyKey("locationIP") -> LynxString("117.104.248.211"))
    val nodeIndexFilter = NodeFilter(labels.toSeq, map_properties)
    GraphFacadeESIndexTest.db.nodes(nodeIndexFilter).foreach(println)  }
  @Test
  def testRelationIndex(): Unit ={
    //933ms
    val relaTypes = Array("hascreator").map(x => LynxRelationshipType(x))
    val d = LocalDate.of(2011, 8, 30)
    val map_properties = Map(LynxPropertyKey("creationDate") -> LynxDate(d))
    val indexRelationFilter = RelationshipFilter(relaTypes, map_properties)
    GraphFacadeESIndexTest.db.relationships(indexRelationFilter).foreach(println)
  }

  @After
  def onStop(): Unit = {
    GraphFacadeESIndexTest.db.close()
  }
}
