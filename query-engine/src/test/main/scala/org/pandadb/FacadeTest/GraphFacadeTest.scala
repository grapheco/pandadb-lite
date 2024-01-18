package org.pandadb.FacadeTest

import org.apache.commons.io.FileUtils
import org.grapheco.lynx.types.property.LynxInteger
import org.grapheco.pandadb.GraphDatabaseBuilder
import org.grapheco.pandadb.test.TestUtils
import org.junit.{After, Assert, BeforeClass, Test}
import org.pandadb.FacadeTest.GraphFacadeTest.outputPath

import java.io.File
/**
 * @ClassName GraphFacadeTest
 * @Description TODO
 * @Author huchuan
 * @Date 2022/3/25
 * @Version 0.1
 */

object GraphFacadeTest {
  val outputPath = s"D:/testOutput"

  @BeforeClass
  def onStart(): Unit = {
    val file = new File(outputPath)
    if(file.exists()) FileUtils.deleteDirectory(file)
  }
}
class GraphFacadeTest {
  val db = GraphDatabaseBuilder.newEmbeddedDatabase(outputPath)

  @Test
  def test(): Unit ={
    db.cypher("create (a:DB{name: 'panda'})-[:use]->(b:RocksDB)")
    db.cypher("match (n) return n").show()
  }

  @Test
  def test1(): Unit = {
    db.cypher("Create(n:Person{name:'Bob'})")
    db.cypher("Match(n) WHERE n.name='Bob' Set n.age=30")
    val result = db.cypher("Match(n) Where n.name='Bob' return n.age as age").records()
    val age = result.toSeq.head("age").asInstanceOf[LynxInteger].value.toInt
    Assert.assertEquals(30, age)
  }

  @Test
  def close():Unit={
    db.close()
    val file = new File(outputPath)
    if (file.exists()) FileUtils.deleteDirectory(file)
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
