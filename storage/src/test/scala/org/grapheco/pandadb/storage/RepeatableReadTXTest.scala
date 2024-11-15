package org.grapheco.pandadb.storage

import org.grapheco.pandadb.serializer.{BaseSerializer, NodeSerializer}
import org.grapheco.pandadb.store.storage.{RocksDBStorage, RocksDBStorageFactory}
import org.grapheco.pandadb.store.transaction
import org.grapheco.pandadb.store.transaction.{IsolationLevel, TransactionConfig}
import org.grapheco.pandadb.test.TestUtils
import org.junit.Assert
import org.junit.jupiter.api.Test
import org.rocksdb.WriteBatch

import scala.concurrent._
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration.Duration

/**
 * @Author renhao
 * @Description:
 * @Data 2024/9/13 14:04
 * @Modified By:
 */
class RepeatableReadTXTest {

  @Test
  def Repeatable(): Unit = {
    val dbPath = TestUtils.getModuleRootPath+"/src/test/testInput/tx.db"
    TestUtils.checkAndDeleteFolder(dbPath)
    val db = RocksDBStorageFactory.getTXDB(dbPath)

    val tx = db.beginTransaction()
    tx.put(BaseSerializer.encodeLong(1L), BaseSerializer.encodeAny("a"))
    val value = tx.get(BaseSerializer.encodeLong(1L))
    Assert.assertTrue(BaseSerializer.decodeAny(value)=="a")
    tx.commit()
    tx.close()

    val f1 = Future{
      val tx = db.beginTransaction()
      Thread.sleep(500)
      tx.put(BaseSerializer.encodeLong(1L), BaseSerializer.encodeAny("b"))
      val value = tx.get(BaseSerializer.encodeLong(1L))
      Assert.assertTrue(BaseSerializer.decodeAny(value)=="b")
      tx.commit()
      tx.close()
    }
    val f2 = Future{
      Thread.sleep(1000)
      val tx = db.beginTransaction()
      tx.put(BaseSerializer.encodeLong(1L), BaseSerializer.encodeAny("c"))
      Thread.sleep(1500)
      tx.commit()
      tx.close()
    }
    val f3 = Future{
      val tx = db.beginTransaction()
      val value = BaseSerializer.decodeAny(tx.get(BaseSerializer.encodeLong(1L)))
      Assert.assertTrue(value=="a")
      Thread.sleep(700)
      val tx1 = db.beginTransaction()
      Assert.assertTrue(BaseSerializer.decodeAny(tx.get(BaseSerializer.encodeLong(1L)))=="a")
      Assert.assertTrue(BaseSerializer.decodeAny(tx1.get(BaseSerializer.encodeLong(1L)))=="b")
      tx1.close()
      Thread.sleep(1200)
      val tx2 = db.beginTransaction()
      Assert.assertTrue(BaseSerializer.decodeAny(tx.get(BaseSerializer.encodeLong(1L)))=="a")
      Assert.assertTrue(BaseSerializer.decodeAny(tx2.get(BaseSerializer.encodeLong(1L)))=="b")
      tx2.close()
      Thread.sleep(1700)
      val tx3 = db.beginTransaction()
      Assert.assertTrue(BaseSerializer.decodeAny(tx.get(BaseSerializer.encodeLong(1L)))=="a")
      Assert.assertTrue(BaseSerializer.decodeAny(tx3.get(BaseSerializer.encodeLong(1L)))=="c")
      tx3.close()
      tx.commit()
      tx.close()
    }
    Await.result(f1, Duration.Inf)
    Await.result(f2, Duration.Inf)
    Await.result(f3, Duration.Inf)
    db.close()
    TestUtils.checkAndDeleteFolder(dbPath)
  }

  @Test
  def writeConflictTest(): Unit = {
    val dbPath = TestUtils.getModuleRootPath+"/src/test/testInput/tx.db"
    TestUtils.checkAndDeleteFolder(dbPath)
    val db = RocksDBStorageFactory.getTXDB(dbPath)

    val tx = db.beginTransaction()
    tx.put(BaseSerializer.encodeLong(1L), BaseSerializer.encodeAny("a"))
    val value = tx.get(BaseSerializer.encodeLong(1L))
    Assert.assertTrue(BaseSerializer.decodeAny(value)=="a")
    tx.commit()
    tx.close()

    val f1 = Future{
      val tx = db.beginTransaction()
      tx.put(BaseSerializer.encodeLong(1L), BaseSerializer.encodeAny("b"))
      val value = tx.get(BaseSerializer.encodeLong(1L))
      Assert.assertTrue(BaseSerializer.decodeAny(value)=="b")
      Thread.sleep(200)
      tx.commit()
      tx.close()
    }
    val f2 = Future{
      val tx = db.beginTransaction(TransactionConfig.builder().setIsolationLevel(IsolationLevel.RepeatableRead).build())
      val value = BaseSerializer.decodeAny(tx.get(BaseSerializer.encodeLong(1L)))
      println(value)
      Thread.sleep(1400)
      try{
        tx.put(BaseSerializer.encodeLong(1L), BaseSerializer.encodeAny(value + "c"))
      }catch {
        case e: Exception => println(e.getMessage)
          Assert.assertTrue(e.getMessage=="Busy")
      }
      Thread.sleep(1500)
      println(BaseSerializer.decodeAny(tx.get(BaseSerializer.encodeLong(1L))))
      tx.commit()
      tx.close()
    }
    val f3 = Future{
      Thread.sleep(2000)
      val tx = db.beginTransaction()
      tx.put(BaseSerializer.encodeLong(1L), BaseSerializer.encodeAny("d"))
      val value = tx.get(BaseSerializer.encodeLong(1L))
      Assert.assertTrue(BaseSerializer.decodeAny(value)=="d")
      tx.commit()
      tx.close()
    }
    Await.result(f1, Duration.Inf)
    Await.result(f2, Duration.Inf)
    Await.result(f3, Duration.Inf)
    db.close()
    TestUtils.checkAndDeleteFolder(dbPath)
  }


}
