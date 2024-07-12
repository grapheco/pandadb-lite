package org.pandadb.FacadeTest

import org.grapheco.lynx.LynxResult
import org.grapheco.pandadb.GraphDataBaseBuilder
import org.grapheco.pandadb.facade.GraphDatabaseService
import org.grapheco.pandadb.importer.PandaImporter
import org.grapheco.pandadb.test.TestUtils
import org.grapheco.pandadb.util.Logging
import org.junit.{After, BeforeClass, Test}

object GraphFadeTest{
  var db: GraphDatabaseService = _
  var dbPath = TestUtils.getModuleRootPath+"/src/main/resources/testData/test.db"
  TestUtils.checkAndDeleteFolder(dbPath)
  @BeforeClass
  def onStart(): Unit = {
    var script = Array(s"--db-path=${dbPath}", s"--delimeter=|", s"--array-delimeter=;")
    val commentDataPath = "--nodes=" + s"${TestUtils.getModuleRootPath}/src/main/resources/testData/comment.csv"
    val personDataPath = "--nodes=" + s"${TestUtils.getModuleRootPath}/src/main/resources/testData/person.csv"
    val relationDataPath = "--relationships=" + s"${TestUtils.getModuleRootPath}/src/main/resources/testData/comment_hasCreator_person.csv"
    script = script ++ Array(commentDataPath,personDataPath,relationDataPath)
    PandaImporter.main(script)
    db = GraphDataBaseBuilder.newEmbeddedDatabase(dbPath)
  }
}

class GraphFadeTest extends Logging{

  @Test
  def matchTest(): Unit = execute("match t = (p:person{id: '219791209300010'})-[r]-(n) return t limit 10")

  @Test
  def indexTest(): Unit ={
    execute("create (n: Person{name: 'test'})")
    execute("create index on:Person(name)")// TODO support execute("CREATE INDEX FOR (n:Person) ON (n.name)")
    List.range(0, 100).foreach(print(_))
    execute("drop index on:Person(name)")
  }

  @After
  def onStop(): Unit = {
    GraphFadeTest.db.close()
  }

  private def execute(cypher: String): LynxResult= {
    val tx = GraphFadeTest.db.beginTransaction()
    var result: LynxResult = null
    try{
      result = tx.executeQuery(cypher)
      result.show()
      tx.commit()
      result
    }catch {
      case e:Exception =>
        tx.rollback()
        throw e
    }finally {
      tx.close()
    }
  }
}