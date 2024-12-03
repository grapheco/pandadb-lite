package org.pandadb.FacadeTest

import org.grapheco.lynx.types.property.LynxNull
import org.grapheco.pandadb.GraphDataBaseBuilder
import org.grapheco.pandadb.facade.GraphDatabaseService
import org.grapheco.pandadb.test.TestUtils
import org.junit.{After, BeforeClass, Test, Assert}

object GraphModelTest{
  val dbPath = s"${TestUtils.getModuleRootPath}/graph.db"
  var db: GraphDatabaseService = _

  @BeforeClass
  def onStart(): Unit = {
    TestUtils.checkAndDeleteFolder(dbPath)
    db = GraphDataBaseBuilder.newEmbeddedDatabase(dbPath)
  }
}

class GraphModelTest {
  val embedded = GraphModelTest.db
  @Test
  def deleteProperties(): Unit = {
    val tx = embedded.beginTransaction()
    tx.executeQuery(
      """
        |create (n:Person{name:'Jack',age:18})
        |""".stripMargin)
    val result = tx.executeQuery(
      """
        |match (n:Person) return n.age as age, n.name as name
        |""".stripMargin)
    Assert.assertTrue(result.records().next().get("name").get.value.asInstanceOf[String].equals("Jack"))
    Assert.assertTrue(result.records().next().get("age").get.value.asInstanceOf[Long].equals(18L))
    tx.executeQuery(
      """
        |match (n:Person) remove n.age
        |""".stripMargin)
    val result1 = tx.executeQuery(
      """
        |match (n:Person) return n.age as age, n.name as name
        |""".stripMargin)
    Assert.assertTrue(result1.records().next().get("name").get.value.asInstanceOf[String].equals("Jack"))
    Assert.assertTrue(result1.records().next().get("age").get.equals(LynxNull))
    tx.commit()
    tx.close()
  }


  @After
  def onStop(): Unit = {
    GraphModelTest.db.close()
  }
}
