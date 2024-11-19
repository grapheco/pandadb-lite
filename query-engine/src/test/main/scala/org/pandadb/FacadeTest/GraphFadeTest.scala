package org.pandadb.FacadeTest

import org.grapheco.lynx.LynxResult
import org.grapheco.pandadb.{GraphDataBaseBuilder, PandaInstanceContext}
import org.grapheco.pandadb.facade.GraphDatabaseService
import org.grapheco.pandadb.importer.PandaImporter
import org.grapheco.pandadb.test.TestUtils
import org.grapheco.pandadb.util.Logging
import org.junit.{AfterClass, BeforeClass, Test}
import org.pandadb.FacadeTest.SystemFacadeTest.{confPath, dbPath}

object GraphFadeTest{
  var db: GraphDatabaseService = _
  var dbPath = TestUtils.getModuleRootPath+"/src/main/resources/testData/test.db"

  PandaInstanceContext.initialize(confPath, dbPath)

  @BeforeClass
  def onStart(): Unit = {
    TestUtils.checkAndDeleteFolder(dbPath)
    var script = Array(s"--db-path=${dbPath}", s"--delimeter=|", s"--array-delimeter=;")
    val commentDataPath = "--nodes=" + s"${TestUtils.getModuleRootPath}/src/main/resources/testData/comment.csv"
    val personDataPath = "--nodes=" + s"${TestUtils.getModuleRootPath}/src/main/resources/testData/person.csv"
    val relationDataPath = "--relationships=" + s"${TestUtils.getModuleRootPath}/src/main/resources/testData/comment_hasCreator_person.csv"
    script = script ++ Array(commentDataPath,personDataPath,relationDataPath)
    PandaImporter.main(script)
    db = GraphDataBaseBuilder.newEmbeddedDatabase(dbPath)
  }

  @AfterClass
  def onStop(): Unit = {
    GraphFadeTest.db.close()
  }
}

class GraphFadeTest extends Logging{

  @Test
  def matchEmptyRelationsTest(): Unit ={
    val graphService = GraphFadeTest.db
    val tx = graphService.beginTransaction()
    var result: LynxResult = null
    try{
      result = tx.executeQuery(
        """
          |match (p: None)-[r: NoneR]-(n: None2) return p, n limit 10
          |""".stripMargin)
      result.show()
      tx.commit()
    }catch {

      case e:Exception =>
        tx.rollback()
        throw e
    }finally {
      tx.close()
    }
  }

  @Test
  def matchTest(): Unit ={
    val graphService = GraphFadeTest.db
    val tx = graphService.beginTransaction()
    var result: LynxResult = null
    try{
      result = tx.executeQuery(
        """
          |match t = (p:person{id: '219791209300010'})-[r]-(n) return t limit 10
          |""".stripMargin)
      result.show()
      tx.commit()
    }catch {
      case e:Exception =>
        tx.rollback()
        throw e
    }finally {
      tx.close()
    }
  }

  @Test
  def createTest(): Unit = {
    val graphService = GraphFadeTest.db
    graphService.executeQuery("create (a:DB{name: 'panda1', id:1})-[:use]->(b:RocksDB1);")
    graphService.executeQuery("create (a:DB{name: 'panda2', id:2})-[:use]->(b:RocksDB2);")
    graphService.executeQuery("Match(n2) Return n2.id, n2.name;", l=> l.show())
  }
  @Test
  def indexTest(): Unit ={
    for(i <- 0 to 50){
      execute("create (n: Person{name: 'test'})")
    }
    val db = GraphFadeTest.db
    val tx = db.beginTransaction()
    tx.executeQuery("create index on:Person(name)")
    Thread.sleep(2000)
    tx.commit()
    tx.close()
    // TODO support execute("CREATE INDEX FOR (n:Person) ON (n.name)")
    execute("drop index on:Person(name)")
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