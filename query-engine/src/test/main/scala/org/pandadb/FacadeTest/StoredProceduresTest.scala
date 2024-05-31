package org.pandadb.FacadeTest

import org.grapheco.pandadb.{GraphDataBaseBuilder, GraphDataBaseService}
import org.grapheco.pandadb.test.TestUtils
import org.grapheco.pandadb.facade.GraphFacade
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

    val result = StoredProceduresTest.db.cypherTransactionally(
      """
        |call db.test.add(12, 34)
        |""".stripMargin)
    result.show()

  }

  @After
  def onStop(): Unit = {
    StoredProceduresTest.db.close()
  }
}
