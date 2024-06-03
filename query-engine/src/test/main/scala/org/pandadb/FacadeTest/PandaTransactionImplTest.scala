package org.pandadb.FacadeTest

import org.apache.commons.io.FileUtils
import org.grapheco.lynx.types.property.LynxInteger
import org.grapheco.pandadb.GraphDataBaseBuilder
import org.grapheco.pandadb.test.TestUtils
import org.junit.{After, Assert, BeforeClass, Test}
import org.pandadb.FacadeTest.PandaTransactionImplTest.outputPath

import java.io.File
/**
 * @ClassName PandaTransactionImplTest
 * @Description TODO
 * @Author huchuan
 * @Date 2022/3/25
 * @Version 0.1
 */

object PandaTransactionImplTest {
  val outputPath = s"${TestUtils.getModuleRootPath}/testOutput"

  @BeforeClass
  def onStart(): Unit = {
    val file = new File(outputPath)
    if(file.exists()) FileUtils.deleteDirectory(file)
  }
}
class PandaTransactionImplTest {
  val db = GraphDataBaseBuilder.newEmbeddedDatabase(outputPath)

  @Test
  def test(): Unit ={
    db.executeQuery("create (a:DB{name: 'panda'})-[:use]->(b:RocksDB)")
    db.executeQuery("match (n) return n")
  }

  @Test
  def test1(): Unit = {
    db.executeQuery("Create(n:Person{name:'Bob'})")
    db.executeQuery("Match(n) WHERE n.name='Bob' Set n.age=30")
    val result = db.executeQuery("Match(n) Where n.name='Bob' return n.age as age")
//    val age = result.toSeq.head("age").asInstanceOf[LynxInteger].value.toInt
//    Assert.assertEquals(30, age)
  }

  @After
  def onClose(): Unit = {
    db.close()
    val file = new File(outputPath)
    if(file.exists()) FileUtils.deleteDirectory(file)
  }

  def test2:Unit = {

  }
}
