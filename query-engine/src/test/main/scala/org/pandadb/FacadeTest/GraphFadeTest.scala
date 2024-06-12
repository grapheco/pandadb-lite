package org.pandadb.FacadeTest

import org.grapheco.lynx.LynxResult
import org.grapheco.pandadb.GraphDataBaseBuilder
import org.grapheco.pandadb.facade.GraphDatabaseService
import org.grapheco.pandadb.importer.PandaImporter
import org.grapheco.pandadb.store.meta.DBNameMap
import org.grapheco.pandadb.store.node.{NodeStoreAPI, NodeStoreTransactionAPI}
import org.grapheco.pandadb.store.storage.{KeyValueDB, RocksDBStorage}
import org.grapheco.pandadb.test.TestUtils
import org.grapheco.pandadb.util.{Logging, PluginUtil}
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
  @After
  def onStop(): Unit = {
    GraphFadeTest.db.close()
  }
}