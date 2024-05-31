package org.pandadb.FacadeTest

import org.grapheco.lynx.LynxResult
import org.grapheco.lynx.runner.{NodeFilter, RelationshipFilter}
import org.grapheco.lynx.types.LynxValue
import org.grapheco.pandadb.{GraphDataBaseBuilder, GraphDataBaseService, GraphDataBaseServiceImpl, PandaInstanceContext}
import org.grapheco.lynx.types.structural._
import org.grapheco.lynx.types.property.{LynxInteger, LynxString}
import org.grapheco.lynx.types.time.{LynxDate, LynxDateTime}
import org.grapheco.pandadb.graph.{LynxNodeId, PandaNode}
import org.grapheco.pandadb.util.{Logging, TimeUtil}
import org.junit.{After, BeforeClass, Test}
import org.pandadb.FacadeTest.GraphFacadeESIndexTest.db

import java.time.LocalDate
import scala.collection.parallel._

object GraphFacadeESIndexTest{
  var db: GraphDataBaseServiceImpl = _
//  var dbPath = "/data/renhao/bio/ldbc_1000_cf.db"
//  var dbPath = "/data/renhao/bio/ldbc_1000_new.db"
  var dbPath = "/Users/renhao/IdeaProjects/pandadb-lite-100billion_blob_storage_dev/tools/data-importer/testImporter/test.db"
  @BeforeClass
  def onStart(): Unit = {
//    dbPath = "/data/renhao/bio/ldbc_1000_newcf.db"
    db = GraphDataBaseBuilder.newEmbeddedDatabase(dbPath).asInstanceOf[GraphDataBaseServiceImpl]
  }


  def runTX(cypher: String, params: Map[String, Any] = Map.empty[String, Any]): Unit = {
    val tx = db.beginTransaction()
    var result: LynxResult = null
    try{
      result = tx.cypher(
        """
          |match t = (p:person{id: '219791209300010'})-[r]-(n) return t limit 10
          |""".stripMargin)
    }catch {

      case e:Exception =>
        tx.rollback()
        throw e
    }
    tx.commit()
    tx.close()
    result.show()
  }
}

class GraphFacadeESIndexTest extends Logging{

  @Test
  def tt123(): Unit = {
//    val result1 = GraphFacadeESIndexTest.runTX(
//      """
//        |match t = (p:person{id: '219791209300010'})-[r]-(n) return t limit 10
//        |""".stripMargin)
//    result1.show()
    val ddd = GraphFacadeESIndexTest.db
    val tx = ddd.beginTransaction()
    var result: LynxResult = null
    try{
      result = tx.cypher(
        """
          |match t = (p:person{id: '219791209300010'})-[r]-(n) return t limit 10
          |""".stripMargin)
    }catch {

      case e:Exception =>
        tx.rollback()
        throw e
    }

    result.show()
    tx.commit()
    tx.close()
  }

  @Test
  def test(): Unit ={

    for (item <- 0 to 100000) {
      if (item == 5000) {
//        val iterator: Iterator[Long] = (0L to 2000L).iterator
//        GraphFacadeESIndexTest.db.getNodeStore.deleteNodes(iterator)
//        logger.info("删除数据")

//        GraphFacadeESIndexTest.db.deleteNodesSafely(iterator.map(LynxNodeId(_)), false)
        GraphFacadeESIndexTest.db.cypherTransactionally("match (n:brother1) delete n")
      }
//      val array = Array(Map("name" -> s"LiGang${item}", "age" -> 18, "gender" -> true, "id" -> 19890406L), Map("name" -> s"JiangLei${item}", "age" -> 8, "gender" -> true, "id" -> 19890406L))
//      GraphFacadeESIndexTest.db.addNode(Option(item+2000001.toLong), Seq("brother1"), Map("name" -> s"LiGang${item}", "age" -> 18, "gender" -> true, "id" -> 19890406L))
//      GraphFacadeESIndexTest.db.addNode(Option((item+3000001).toLong), Seq("brother1"), Map("name" -> s"LiGang${item}", "age" -> 18, "gender" -> true, "id" -> 19890406L))
      logger.info(s"插入${item}条数据")
      val re = GraphFacadeESIndexTest.db.cypherTransactionally(
        """
          |unwind $batchs as number create(n:brother2) set n.name = number.name,n.age = number.age
          |""".stripMargin, Map("batchs" -> Array(Map("name" -> s"LiGang${item}", "age" -> 18, "gender" -> true, "id" -> 19890406L), Map("name" -> s"JiangLei${item}", "age" -> 8, "gender" -> true, "id" -> 19890406L))))
      re.show()
//      GraphFacadeESIndexTest.db.addNode(Option(item+4000001.toLong), Seq("brother3"), Map("name" -> s"LiGang${item}", "age" -> 18, "gender" -> true, "id" -> 19890406L))
    }
  }

  @Test
  def temp(): Unit ={
    val ddd = GraphFacadeESIndexTest.db
    val tx = ddd.beginTransaction()
    var result: LynxResult = null
    try{
      result = tx.cypher(
        """
          |match t = (p:person{id: '219791209300010'})-[r]-(n) return t limit 10
          |""".stripMargin)
    }catch {

      case e:Exception =>
        tx.rollback()
        throw e
    }
    result.show()
    tx.commit()
    tx.close()


  }
  @Test
  def m1(): Unit ={
    val result1: LynxResult = GraphFacadeESIndexTest.db.cypherTransactionally(
      """
        |match t = (p:person{id: '219791209300010'})-[r]-(n) return t limit 10
        |""".stripMargin)
    result1.records().foreach(println)
  }
  @Test
  def m1_api: Unit ={
    val startNodeFilter = NodeFilter(Seq(LynxNodeLabel("Person")),Map(LynxPropertyKey("id")->LynxInteger(21990232901809L)),Map(LynxPropertyKey("id")->org.grapheco.lynx.runner.EQUAL))
    val endNodeFilter = NodeFilter(Seq(LynxNodeLabel("Person")), Map(LynxPropertyKey("firstName")->LynxValue("Carlos")), Map(LynxPropertyKey("firstName")->org.grapheco.lynx.runner.EQUAL))
//    val endNodeFilter = NodeFilter(Seq(LynxNodeLabel("Person")), Map.empty, Map.empty)
    val relFilter = RelationshipFilter(Seq(LynxRelationshipType("KNOWS")), Map.empty)
    val direction = org.opencypher.v9_0.expressions.SemanticDirection.OUTGOING
//    (21990232851588,A.)
    val upperLimit = 4
    val lowLimit = 3
//    val result = GraphFacadeESIndexTest.db.paths(startNodeFilter,relFilter,endNodeFilter,direction,upperLimit,lowLimit)

//    val leftPaths = GraphFacadeESIndexTest.db.nodes(startNodeFilter).flatMap(originStation=> GraphFacadeESIndexTest.db.expandNonStop(originStation, relFilter, direction, lowLimit)).toList
//    val result1 = GraphFacadeESIndexTest.db.nodes(endNodeFilter)
//      .toParArray.flatMap(GraphFacadeESIndexTest.db.extendPathByStop(leftPaths,relFilter,_,direction,1)).toIterator
//    val result = GraphFacadeESIndexTest.db.extendPathByStop(leftPaths,relFilter,endNodeFilter,direction,1)
//    val result = GraphFacadeESIndexTest.db.nodes(startNodeFilter).toParArray.flatMap(node=>{
//      val firstStops = GraphFacadeESIndexTest.db.expandNonStop(node, relFilter, direction, 3)
//      val leftSteps = Math.min(upperLimit, 100) - 3 // TODO set a super upperLimit
//      firstStops.flatMap(p => GraphFacadeESIndexTest.db.extendPath(p, relFilter, direction, leftSteps))
//    })
//    logger.info("#####"+result.length )
  }
  @Test
  def m2_api(): Unit ={
//    val startNodeFilter = NodeFilter(Seq(LynxNodeLabel("Person")),Map(LynxPropertyKey("id")->LynxInteger(19791209755409L)),Map(LynxPropertyKey("id")->org.grapheco.lynx.runner.EQUAL))
    val relFilter = RelationshipFilter(Seq(LynxRelationshipType("KNOWS")), Map.empty)
    val direction = org.opencypher.v9_0.expressions.SemanticDirection.OUTGOING
    val reversal_direction = org.opencypher.v9_0.expressions.SemanticDirection.INCOMING
    val startNode = PandaNode(2205793540L,Seq(),Seq[(String,LynxValue)]())

    val startNodeFilter = NodeFilter(Seq(LynxNodeLabel("Person")), Map(LynxPropertyKey("id") -> LynxInteger(21990232716620L)), Map(LynxPropertyKey("id") -> org.grapheco.lynx.runner.EQUAL))
    val endNodeFilter = NodeFilter(Seq(LynxNodeLabel("Person")), Map(LynxPropertyKey("firstName") -> LynxValue("Meera")), Map(LynxPropertyKey("firstName") -> org.grapheco.lynx.runner.EQUAL))

//    val leftPaths = GraphFacadeESIndexTest.db.nodes(startNodeFilter).toParArray.flatMap(start => GraphFacadeESIndexTest.db.expandNonStop(start, relFilter, direction, 3))
//    val rightPaths = GraphFacadeESIndexTest.db.nodes(endNodeFilter).toParArray.flatMap(end => GraphFacadeESIndexTest.db.expandNonStop(end, relFilter, reversal_direction, 1)).map(_.reversed)

//    val steps = 2
//    val result = GraphFacadeESIndexTest.db.expandNonStop(startNode, relFilter, direction, 3)
//    logger.info(result.length)
//    val paths = GraphFacadeESIndexTest.db.expandByStop(startNodeFilter, endNodeFilter, relFilter, direction, 3)
//    logger.info(leftPaths.length)
  }
  @Test
  def m3_api(): Unit ={
//    val paths1 = GraphFacadeESIndexTest.db.getOutRelationships(2205793540L, Option(12))
//    val keysByPath1: List[(Long, Int)] = paths1.map(p=>(p.endNode.id.value.asInstanceOf[Long],12)).toList
//    val paths2 = GraphFacadeESIndexTest.db.getOutRelationships(keysByPath1: _*).map(_.toLynxPath.reversed)
//    val endNodeFilter = NodeFilter(Seq(LynxNodeLabel("Person")), Map(LynxPropertyKey("firstName") -> LynxValue("Meera")), Map(LynxPropertyKey("firstName") -> org.grapheco.lynx.runner.EQUAL))
//    val iter = GraphFacadeESIndexTest.db.nodes(endNodeFilter).toList
//    val pathRights = GraphFacadeESIndexTest.db.getOutRelationships(iter.map(p=>(p.id.value.asInstanceOf[Long],12)): _*)
//      .map(_.toLynxPath.reversed)
//
//    val rightMap = pathRights.map(p => (p.startNode.get.id, p)).toList.groupBy(_._1).mapValues(_.map(_._2))
//    val resultPaths = paths2.flatMap(path => {
//      val leftNode: LynxNode = path.endNode.get
//      if (rightMap.get(leftNode.id).nonEmpty) {
//        rightMap.get(leftNode.id).get.map(_.connectLeft(path))
//      } else {
//        List.empty[LynxPath]
//      }
//    })
//
//    logger.info(resultPaths.length)
  }
  @Test
  def m4_api(): Unit ={
//    val endNodeFilter = NodeFilter(Seq(LynxNodeLabel("Person")), Map(LynxPropertyKey("firstName")->LynxValue("Meera")), Map(LynxPropertyKey("firstName")->org.grapheco.lynx.runner.EQUAL))
//    val iter = GraphFacadeESIndexTest.db.nodes(endNodeFilter)
//    iter.foreach(println)
  }
  @Test
  def indexingTest(): Unit = {
//    GraphFacadeESIndexTest.db.cypher("create index on :Message(id)")
//    GraphFacadeESIndexTest.db.cypher("create index on :tag(name)")
//    GraphFacadeESIndexTest.db.cypher("create index on :person(gender)")
  }


  @Test
  def dropIndex(): Unit ={
//    GraphFacadeESIndexTest.db.cypher("drop index on :Person(id)")
//    GraphFacadeESIndexTest.db.cypher("drop index on :tag(name)")
//    GraphFacadeESIndexTest.db.cypher("drop index on :person(gender)")
  }

  @Test
  def exactlyIndexPerformingTest(): Unit = {
    TimeUtil.enableTiming = true
    TimeUtil.timing("timing match without index", GraphFacadeESIndexTest.db.cypherTransactionally("match (n: person{gender: 'male'}) return count(n)").show())
    GraphFacadeESIndexTest.db.cypherTransactionally("drop index on :person(gender)")
    GraphFacadeESIndexTest.db.cypherTransactionally("create index on :person(gender)")
    TimeUtil.timing("timing match with index", GraphFacadeESIndexTest.db.cypherTransactionally("match (n: person{gender: 'male'}) return count(n)").show())
    TimeUtil.timing("timing match with index", GraphFacadeESIndexTest.db.cypherTransactionally("match (n: person{gender: 'male'}) return count(n)").show())
  }

  @Test
  def testNodeIndex(): Unit ={
    //985ms
    val labels = Array("comment").map(x => new LynxNodeLabel(x))
    val map_properties = Map(LynxPropertyKey("locationIP") -> LynxString("117.104.248.211"))
    val nodeIndexFilter = NodeFilter(labels.toSeq, map_properties)
//    GraphFacadeESIndexTest.db.nodes(nodeIndexFilter).foreach(println)
  }
  @Test
  def testRelationIndex(): Unit ={
    //933ms
    val relaTypes = Array("hascreator").map(x => LynxRelationshipType(x))
    val d = LocalDate.of(2011, 8, 30)
    val map_properties = Map(LynxPropertyKey("creationDate") -> LynxDate(d))
    val indexRelationFilter = RelationshipFilter(relaTypes, map_properties)
//    GraphFacadeESIndexTest.db.relationships(indexRelationFilter).foreach(println)
  }

  @After
  def onStop(): Unit = {
    GraphFacadeESIndexTest.db.close()
  }
}