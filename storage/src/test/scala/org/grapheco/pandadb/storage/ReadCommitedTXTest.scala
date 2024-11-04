package org.grapheco.pandadb.storage

import org.grapheco.pandadb.serializer.{BaseSerializer, NodeSerializer}
import org.grapheco.pandadb.store.storage.RocksDBStorageFactory
import org.grapheco.pandadb.store.transaction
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
 * @Data 2024/5/30 19:30
 * @Modified By:
 */
class RocksDBStorageTXTest {

  @Test
  def rollBackTest(): Unit = {
    val dbPath = TestUtils.getModuleRootPath+"/src/test/testInput/tx.db"
    TestUtils.checkAndDeleteFolder(dbPath)
    val db = RocksDBStorageFactory.getTXDB(dbPath)
    val tx = db.beginTransaction()
    tx.put(BaseSerializer.encodeLong(1L), BaseSerializer.encodeAny("a"))
    val value = tx.get(BaseSerializer.encodeLong(1L))
    Assert.assertTrue(BaseSerializer.decodeAny(value)=="a")
    tx.rollback()
    tx.close()
    val tx1 = db.beginTransaction()
    val value1 = tx1.get(BaseSerializer.encodeLong(1L))
    Assert.assertTrue(value1==null)
    tx1.commit()
    tx1.close()
    db.close()
    TestUtils.checkAndDeleteFolder(dbPath)
  }

  @Test
  def commitTest(): Unit = {
    val dbPath = TestUtils.getModuleRootPath+"/src/test/testInput/tx.db"
    TestUtils.checkAndDeleteFolder(dbPath)
    val db = RocksDBStorageFactory.getTXDB(dbPath)
    val tx = db.beginTransaction()
    tx.put(BaseSerializer.encodeLong(1L), BaseSerializer.encodeAny("a"))
    val value = tx.get(BaseSerializer.encodeLong(1L))
    Assert.assertTrue(BaseSerializer.decodeAny(value)=="a")
    tx.commit()
    tx.close()
    val tx1 = db.beginTransaction()
    val value1 = tx1.get(BaseSerializer.encodeLong(1L))
    Assert.assertTrue(BaseSerializer.decodeAny(value1)=="a")
    tx1.commit()
    tx1.close()
    db.close()
    TestUtils.checkAndDeleteFolder(dbPath)
  }

  @Test
  def writeLockTest(): Unit = {
    val dbPath = TestUtils.getModuleRootPath+"/src/test/testInput/tx.db"
    TestUtils.checkAndDeleteFolder(dbPath)
    val db = RocksDBStorageFactory.getTXDB(dbPath)

    val f1 = Future{
      val tx = db.beginTransaction()
      Thread.sleep(100)
      tx.put(BaseSerializer.encodeLong(1L), BaseSerializer.encodeAny("a"))
      val value = tx.get(BaseSerializer.encodeLong(1L))
      Assert.assertTrue(BaseSerializer.decodeAny(value)=="a")
      tx.commit()
      tx.close()
    }
    val f2 = Future{
      val tx = db.beginTransaction()
      tx.put(BaseSerializer.encodeLong(1L), BaseSerializer.encodeAny("b"))
      Thread.sleep(1000)
      tx.commit()
      tx.close()
    }
    val f3 = Future{
      val tx = db.beginTransaction()
      Thread.sleep(500)
      val value = tx.get(BaseSerializer.encodeLong(1L))
      Assert.assertTrue(value==null)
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
  def allTest(): Unit = {
    val dbPath = TestUtils.getModuleRootPath+"/src/test/testInput/tx.db"
    TestUtils.checkAndDeleteFolder(dbPath)
    val db = RocksDBStorageFactory.getTXDB(dbPath)
    val tx = db.beginTransaction()
    tx.put(BaseSerializer.encodeLong(1L), BaseSerializer.encodeAny("a"), NodeSerializer.encodeShardKeyByLabel(1))
    tx.put(BaseSerializer.encodeLong(2L), BaseSerializer.encodeAny("b"), NodeSerializer.encodeShardKeyByLabel(2))
    val value = tx.get(BaseSerializer.encodeLong(1L), NodeSerializer.encodeShardKeyByLabel(1))
    Assert.assertTrue(BaseSerializer.decodeAny(value)=="a")
    val iter = tx.newIterator(NodeSerializer.encodeShardKeyByLabel(2))
    while (iter.isValid){
      println(BaseSerializer.decodeLong(iter.key()))
      println(BaseSerializer.decodeAny(iter.value()))
      iter.next()
    }
    iter.close()
    tx.commit()
    tx.close()
    db.close()
    TestUtils.checkAndDeleteFolder(dbPath)
  }

  @Test
  def writeOrDeleteSimultaneously(): Unit = {
    //Simultaneously modify a KV, and the final result is random
    val dbPath = TestUtils.getModuleRootPath+"/src/test/testInput/tx.db"
    TestUtils.checkAndDeleteFolder(dbPath)
    val db = RocksDBStorageFactory.getTXDB(dbPath)

    val f1 = Future{
      val tx = db.beginTransaction()
      tx.put(BaseSerializer.encodeLong(1L), BaseSerializer.encodeAny("a"))
      val value = tx.get(BaseSerializer.encodeLong(1L))
      Assert.assertTrue(BaseSerializer.decodeAny(value)=="a")
      tx.commit()
      tx.close()
    }
    val f2 = Future{
      val tx = db.beginTransaction()
      tx.put(BaseSerializer.encodeLong(1L), BaseSerializer.encodeAny("b"))
      tx.commit()
      tx.close()
    }
    val f3 = Future{
      val tx = db.beginTransaction()
      tx.delete(BaseSerializer.encodeLong(1L))
      tx.commit()
      tx.close()
    }
    val f4 = Future{
      val tx = db.beginTransaction()
      tx.delete(BaseSerializer.encodeLong(1L))
      tx.commit()
      tx.close()
    }

    val f5 = Future{
      val tx = db.beginTransaction()
      Thread.sleep(500)
      val value = tx.get(BaseSerializer.encodeLong(1L))
      println(BaseSerializer.decodeAny(value))
      tx.commit()
      tx.close()
    }

    Await.result(f1, Duration.Inf)
    Await.result(f2, Duration.Inf)
    Await.result(f3, Duration.Inf)
    Await.result(f4, Duration.Inf)
    Await.result(f5, Duration.Inf)
    db.close()
    TestUtils.checkAndDeleteFolder(dbPath)
  }

  @Test
  def readAndWrite(): Unit = {
    val dbPath = TestUtils.getModuleRootPath+"/src/test/testInput/tx.db"
    TestUtils.checkAndDeleteFolder(dbPath)
    val db = RocksDBStorageFactory.getTXDB(dbPath)

    val f1 = Future{
      val tx = db.beginTransaction()
      tx.put(BaseSerializer.encodeLong(1L), BaseSerializer.encodeAny("a"))
      val value = tx.get(BaseSerializer.encodeLong(1L))
      Assert.assertTrue(BaseSerializer.decodeAny(value)=="a")
      println("Data written but not committed："+BaseSerializer.decodeAny(value))
      Thread.sleep(500)
      tx.setState(transaction.TransactionState.PREPARED)
      tx.commit()
      tx.close()
    }
    val f2 = Future{
      val tx2 = db.beginTransaction()
      val value = tx2.get(BaseSerializer.encodeLong(1L))
      Assert.assertTrue(value == null)
      Thread.sleep(1000)
      tx2.commit()
      tx2.close()
    }
    val f3 = Future{
      val tx = db.beginTransaction()
      val iter = tx.newIterator()
      while (iter.isValid){
        println(BaseSerializer.decodeLong(iter.key()))
        println(BaseSerializer.decodeAny(iter.value()))
        iter.next()
      }
      iter.close()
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
  def dirtyRead(): Unit = {
    val dbPath = TestUtils.getModuleRootPath+"/src/test/testInput/tx1.db"
    TestUtils.checkAndDeleteFolder(dbPath)
    val db = RocksDBStorageFactory.getTXDB(dbPath)

    val f1 = Future{
      val tx1 = db.beginTransaction()
      tx1.put(BaseSerializer.encodeLong(1L), BaseSerializer.encodeAny("a"))
      val value = tx1.get(BaseSerializer.encodeLong(1L))
      Assert.assertTrue(BaseSerializer.decodeAny(value)=="a")
      println("Data written but not committed："+BaseSerializer.decodeAny(value))
      Thread.sleep(1000)
      tx1.commit()
      tx1.close()
    }
    val f3 = Future{
      val tx1 = db.beginTransaction()
      tx1.put(BaseSerializer.encodeLong(2L), BaseSerializer.encodeAny("b"))
      Thread.sleep(1000)
      tx1.rollback()
      tx1.close()
    }
    val f2 = Future{
      val tx2 = db.beginTransaction()
      Thread.sleep(500)
      val value = tx2.get(BaseSerializer.encodeLong(1L))
      Assert.assertTrue(value == null)
      println("Read value is null, no dirty read occurred："+value)
      Thread.sleep(800)
      val value1 = tx2.get(BaseSerializer.encodeLong(1L))
      Assert.assertTrue(BaseSerializer.decodeAny(value1)=="a")
      println("The data has been committed：" + BaseSerializer.decodeAny(value1))

      val value2 = tx2.get(BaseSerializer.encodeLong(2L))
      Assert.assertTrue(value2 == null)
      println("The data has been rollback：" + value2)

      tx2.commit()
      tx2.close()
    }
    Await.result(f1, Duration.Inf)
    Await.result(f2, Duration.Inf)
    Await.result(f3, Duration.Inf)
    db.close()
    TestUtils.checkAndDeleteFolder(dbPath)
  }

  @Test
  def writeBatchTest(): Unit = {
    import scala.concurrent.ExecutionContext.Implicits.global
    var indexingQueue = Future(0)
    val dbPath = TestUtils.getModuleRootPath+"/src/test/testInput/tx.db"
    TestUtils.checkAndDeleteFolder(dbPath)
    val db = RocksDBStorageFactory.getTXDB(dbPath)
    val batch = new WriteBatch()
    val tx1 = db.beginTransaction()
    indexingQueue = indexingQueue andThen {
      case _ =>
        try {
          batch.put(BaseSerializer.encodeLong(1L), BaseSerializer.encodeAny("a"))
          tx1.write(batch)
          batch.clear()
          batch.close()
        } catch {
          case e: Exception =>
            throw e
        }
    }
    tx1.commit()
    tx1.close()
  }

}
