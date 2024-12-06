package org.grapheco.pandadb.storage

import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.serializer.BaseSerializer
import org.grapheco.pandadb.store.storage.RocksDBStorageFactory
import org.grapheco.pandadb.test.TestUtils
import org.junit.Test
import org.rocksdb.{TransactionLogIterator, WriteBatch, WriteBatchWithIndex, WriteOptions}

/**
 * @Author renhao
 * @Description:
 * @Data 2024/11/7 16:13
 * @Modified By:
 */
class RocksDBWalUpdateTest {

  @Test
  def m1(): Unit = {
    PandaInstanceContext.setDataPath(Option("/src/test/testInput"))
    val dbPath = TestUtils.getModuleRootPath+"/src/test/testInput/rocks.db"
    val dbPath2 = TestUtils.getModuleRootPath+"/src/test/testInput/rocks1.db"
    TestUtils.checkAndDeleteFile(dbPath)
    TestUtils.checkAndDeleteFile(dbPath2)

    val db = RocksDBStorageFactory.getDB(dbPath)
    val db1 = RocksDBStorageFactory.getDB(dbPath2)
    println(db.getLatestSequenceNumber)
    db.put(BaseSerializer.encodeLong(1L), BaseSerializer.encodeAny("a"))
    println(db.getLatestSequenceNumber)
    db.put(BaseSerializer.encodeLong(2L), BaseSerializer.encodeAny("b"))
    println(db.getLatestSequenceNumber)
    db.put(BaseSerializer.encodeLong(3L), BaseSerializer.encodeAny("c"))
    println(db.getLatestSequenceNumber)

    val iter: TransactionLogIterator= db.getWalIter(1)
    println("----------------------------")
    while (iter.isValid){
      val batch: TransactionLogIterator.BatchResult = iter.getBatch
      println(batch.sequenceNumber())
      val wBatch: WriteBatch = batch.writeBatch()
      val data = wBatch.data()
      val newBatch = new WriteBatch(data)
      db1.write(new WriteOptions(), newBatch)
      wBatch.close()
      newBatch.close()
      iter.next()
    }
    iter.close()
    println("----------------------------")

    val iter_1 = db1.newIterator()
    iter_1.seekToFirst()
    while (iter_1.isValid){
      val key = BaseSerializer.decodeLong(iter_1.key())
      val value = BaseSerializer.decodeAny(iter_1.value())
      println(s"key: $key, value: $value")

      iter_1.next()
    }

    db1.close()
    db.close()
  }
}
