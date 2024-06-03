package org.pandadb.FacadeTest

import org.apache.commons.io.FileUtils
import org.grapheco.lynx.{LynxRecord, LynxResult}
import org.grapheco.pandadb.facade.{GraphDataBaseService, GraphFacade}

import java.io.File
import org.grapheco.pandadb.GraphDataBaseBuilder
import org.junit.{After, Assert, Before, Test}
import org.grapheco.pandadb.test.TestUtils

class PandaTransactionImplNativeFulltextIndexTest {

  val outputRoot: String = s"${TestUtils.getModuleRootPath}/testOutput/NativeFulltextIndexTest"
  var db: GraphDataBaseService = _

  def getRecords(lynxResult: LynxResult): Iterator[LynxRecord] = {
    lynxResult.records()
  }

  @Before
  def init(): Unit = {
    val file: File = new File(s"${outputRoot}")
    if (file.exists()) FileUtils.deleteDirectory(file)
    db = GraphDataBaseBuilder.newEmbeddedDatabase(outputRoot)
    Seq.range(1, 7).map { id => {
      db.executeQuery(
        s"""
          |create (n: Person {name: 'test$id', intro: '$id.person.person', age: ${id}0})
          |""".stripMargin)
      db.executeQuery(
        s"""
           |create (n: Movie {Title: 'test${id}', intro: '${id}.movie.movie', length: ${id}0})
           |""".stripMargin)
      db.executeQuery(
        s"""
           |match (n: Person {name: 'test${id}'}), (m: Movie{Title: 'test${id}'}) create (n) -[r: Direct]->(m);
           |""".stripMargin)

    }}

    db.executeQuery(
      """
        |create index on :Person(name, intro)
        |""".stripMargin)

    Thread.sleep(1000)// wait for index complete
  }

  @After
  def close(): Unit = {
    db.close()
  }

  @Test
  def exactMatchingTest(): Unit = {// TODO change to use kv based text index
    val res = db.executeQuery[Iterator[LynxRecord]](
      """
        |match (n:Person) where n.intro = '2.person.person' return n.name
        |""".stripMargin, getRecords).toArray
    Assert.assertTrue(res.size == 1)
    Assert.assertTrue(res.head.toMap.get("n.name").get.value.asInstanceOf[String]=="test2")
  }

  @Test
  def keywordMatchingTest(): Unit = {
    val res1 = db.executeQuery[Iterator[LynxRecord]]( // TODO distinguish = and contains
      """
        |match (n:Person) where n.intro contains '1.person' return n.name
        |""".stripMargin, getRecords).toArray
    Assert.assertTrue(res1.size == 1)
    Assert.assertTrue(res1.head.toMap.get("n.name").get.value.asInstanceOf[String] == "test1")
  }

  @Test
  def searchAfterCreateNode(): Unit = { // TODO change to use kv based text index
    db.executeQuery[Iterator[LynxRecord]](
      """
        |create (n: Person {name: 'test100', intro: '100.person.person', age: 1000})
        |""".stripMargin,getRecords)

    val res2 = db.executeQuery[Iterator[LynxRecord]](
      """
        |match (n:Person) where n.intro = '100.person.person' return n.age
        |""".stripMargin, getRecords).toArray

    Assert.assertTrue(res2.size == 1)
    Assert.assertTrue(res2.head.toMap.get("n.age").get.value.asInstanceOf[Long] == 1000)
  }

  @Test//(expected = classOf[Exception])
  def createErrorRelTest(): Unit = {
    db.executeQuery(//todo fix bug
      s"""
         |match (n: Person {name: 'test1'}), (m: Person{Title: 'test1'}) create (n) -[r: Direct]->(m);
         |""".stripMargin)
  }

  @Test(expected = classOf[Exception])
  def noLabelTest(): Unit = {
    db.executeQuery(
      """
        |create index on :movie(intro)
        |""".stripMargin)
  }

  @Test(expected = classOf[Exception])
  def duplicatedIndexTest(): Unit = {
    db.executeQuery(
      """
        |create index on :Movie(intro, title)
        |""".stripMargin)
    db.executeQuery(
      """
        |create index on :Movie(Title, intro)
        |""".stripMargin)
  }

  @Test
  def noLabelPropTest(): Unit = { //TODO add label-prop binding? disable attr sharing among different labels
    db.executeQuery(
      """
        |create index on :Movie(name)
        |""".stripMargin)
  }

  @Test(expected = classOf[org.grapheco.pandadb.store.index.IndexUnReadyException])
  def dropIndexUnderBuildingTest(): Unit = {
    db.executeQuery("create index on :Movie(Title)")
    db.executeQuery("drop index on :Movie(Title)")
  }

  @Test(expected = classOf[org.grapheco.pandadb.store.index.IndexNotFoundException])
  def drop404IndexTest(): Unit = {
    db.executeQuery("drop index on :Person(age)")
  }

  @Test//(expected = classOf[org.grapheco.pandadb.store.index.UnsupportedIndexingFieldTypeException])
  def IndexingNonStringFieldTest(): Unit = {
    db.executeQuery("create index on :Person(age)")
    db.executeQuery("create index on :Movie(length)")
  }

  @Test(expected = classOf[org.grapheco.pandadb.store.index.IndexDuplicatedException])
  def concurrentIndexingTest(): Unit = {
    Seq.range(1, 4).par.map{ id => {
    db.executeQuery("create index on :Person(name)")
  }}}

  @Test(expected = classOf[org.grapheco.pandadb.store.index.IndexNotFoundException])
  def concurrentIndexDropTest(): Unit = {
    db.executeQuery("create index on :Person(age)")
    Seq.range(1, 4).par.map{ id => {
      db.executeQuery("drop index on :Person(age)")
    }
    }
  }
}
