package org.pandadb.FacadeTest

import org.grapheco.pandadb.GraphDataBaseBuilder
import org.grapheco.pandadb.test.TestUtils
import org.grapheco.pandadb.facade.GraphDatabaseService
import org.junit.{After, BeforeClass, Test, Assert}


/**
 * @Author: RenHao
 * @Description:
 * @Date: Created at 3/27/24 5:57 PM
 * @Modified By:
 */
object GraphBulkOperatorTest{
  val dbPath = s"${TestUtils.getModuleRootPath}/graph.db"
  var db: GraphDatabaseService = _

  @BeforeClass
  def onStart(): Unit = {
    TestUtils.checkAndDeleteFile(dbPath)
    db = GraphDataBaseBuilder.newEmbeddedDatabase(dbPath)
  }
}

class GraphBulkOperatorTest {
  val embedded = GraphBulkOperatorTest.db
  @Test
  def deleteRelationsTest(): Unit ={
    val tx = embedded.beginTransaction()
    val range = (1 to 100).toList
    range.foreach(id =>{
      tx.executeQuery(
        s"""
          |create (n:Person{id:$id})-[r:workAt]-(m:Org{id:$id})
          |""".stripMargin)
    })
    tx.commit()
    tx.close()
    val tx1 = embedded.beginTransaction()
    val result = tx1.executeQuery("match ()-[r:workAt]-() return count(r) as c")
    val count = result.records().next().get("c").get.value.asInstanceOf[Long]
    Assert.assertTrue(count == 100L)
    tx1.executeQuery("match ()-[r:workAt]->(n) where n.id <11 delete r")
    val count_d1 = tx1.executeQuery("match ()-[r:workAt]-() return count(r) as c")
      .records().next().get("c").get.value.asInstanceOf[Long]
    Assert.assertTrue(count_d1 == 90L)
    tx1.executeQuery("call db.delete.relType(['workAt'])").cache()
    val count_d2 = tx1.executeQuery("match ()-[r:workAt]-() return count(r) as c")
      .records().next().get("c").get.value.asInstanceOf[Long]
    Assert.assertTrue(count_d2 == 0L)
    tx1.commit()
    tx1.close()
  }

  @Test
  def exportJsonTest(): Unit = {
    val tx = embedded.beginTransaction()
    val range = (1 to 100).toList
    range.foreach(id =>{
      tx.executeQuery(
        s"""
           |create (n:Person{id:$id})-[r:workAt]-(m:Org{id:$id})
           |""".stripMargin)
    })
    val exportPath = s"${TestUtils.getModuleRootPath}/data/"
    TestUtils.checkAndDeleteFile(exportPath+"/Person.json")
    tx.executeQuery(
      s"""
        |call db.export.json('Person', '$exportPath')
        |""".stripMargin).show()
    Assert.assertTrue(TestUtils.fileIsExists(exportPath+"/Person.json"))
  }

  @After
  def onStop(): Unit = {
    GraphBulkOperatorTest.db.close()
  }
}
