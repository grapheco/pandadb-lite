package org.pandadb.FacadeTest

import org.apache.commons.io.FileUtils
import org.grapheco.lynx.types.property.LynxInteger
import org.grapheco.pandadb.GraphDataBaseBuilder
import org.grapheco.pandadb.test.TestUtils
import org.junit.{After, Assert, BeforeClass, Test}
import org.pandadb.FacadeTest.PandaTransactionImplTest.outputPath

import java.io.File
import scala.concurrent.{Await, Future}
import scala.concurrent.duration.Duration
import scala.concurrent.ExecutionContext.Implicits.global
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
  def rollBackAndCommitTest(): Unit = {
    val f1 = Future {
      val tx = db.beginTransaction()
      tx.executeQuery("create (n:Person{id:1,name:'张',age:18})").cache()
      tx.allNodes().foreach(println)
      Assert.assertTrue(tx.allNodes().length == 1)
      tx.commit()
      tx.close()
    }
    val f2 = Future {
      val tx = db.beginTransaction()
      tx.executeQuery("create (n:Person{id:2,name:'Li',age:20})").cache()
      tx.allNodes().foreach(println)
      Assert.assertTrue(tx.allNodes().length == 1)
      tx.rollback()
      tx.close()
    }
    val f3 = Future {
      Thread.sleep(3000)
      val tx1 = db.beginTransaction()
      tx1.allNodes().foreach(println)
      Assert.assertTrue(tx1.allNodes().length == 1)
      Assert.assertTrue(tx1.allNodes().next().id.value.asInstanceOf[Long]==1L)
      tx1.commit()
      tx1.close()
    }
    Await.result(f1, Duration.Inf)
    Await.result(f2, Duration.Inf)
    Await.result(f3, Duration.Inf)
  }

  @Test
  def dirtyReadTest(): Unit = {
    val f1 = Future{
      val tx = db.beginTransaction()
      tx.executeQuery("create (n:Person{id:1,name:'张',age:18})")
      Assert.assertTrue(tx.allNodes().length==1)
      tx.commit()
      tx.close()
      val tx2 = db.beginTransaction()
      tx2.executeQuery("create (n:Person{id:3,name:'Li',age:43})")
      tx2.rollback()
      tx2.close()
      val tx1 = db.beginTransaction()
      tx1.executeQuery("create (n:Person{id:2,name:'李',age:8})")
      Thread.sleep(4000)
      tx1.commit()
      tx1.close()
    }
    val f2 = Future{
      Thread.sleep(3000)
      val tx = db.beginTransaction()
      Assert.assertTrue(tx.allNodes().length==1)
      Thread.sleep(5000)
      Assert.assertTrue(tx.allNodes().length==2)
      tx.allNodes().foreach(println)
      tx.commit()
      tx.close()
    }
    Await.result(f1, Duration.Inf)
    Await.result(f2, Duration.Inf)
  }

  @Test
  def test1(): Unit = {
    db.executeQuery("create (n:Person{name:'Bob'})")
    db.executeQuery("Match(n) WHERE n.name='Bob' Set n.age=30")
    db.executeQuery("Match(n) Where n.name='Bob' return n.age as age", l=>{
      val age = l.records().toSeq.head("age").asInstanceOf[LynxInteger].value.toInt
      Assert.assertEquals(30, age)
    })
  }

  @After
  def onClose(): Unit = {
    db.close()
    val file = new File(outputPath)
    if(file.exists()) FileUtils.deleteDirectory(file)
  }
}
