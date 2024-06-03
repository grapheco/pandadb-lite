package org.pandadb.FacadeTest

import org.grapheco.pandadb.GraphDataBaseBuilder
import org.grapheco.pandadb.test.TestUtils
import org.grapheco.pandadb.facade.{GraphDataBaseService, PandaTransactionImpl}
import org.junit.{After, BeforeClass, Test}


/**
 * @Author: RenHao
 * @Description:
 * @Date: Created at 3/27/24 5:57 PM
 * @Modified By:
 */
object StoredProceduresTest{
  val dbPath = s"${TestUtils.getModuleRootPath}/graph.db"
  var db: GraphDataBaseService = _

  @BeforeClass
  def onStart(): Unit = {
    println(dbPath)
    db = GraphDataBaseBuilder.newEmbeddedDatabase(dbPath)
  }
}

class StoredProceduresTest {

  @Test
  def test(): Unit ={

    val result = StoredProceduresTest.db.executeQuery(
      """
        |call db.test.add(12, 34)
        |""".stripMargin)

  }

  @After
  def onStop(): Unit = {
    StoredProceduresTest.db.close()
  }
}
