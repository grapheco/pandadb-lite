package org.grapheco.pandadb.APITest

import org.apache.commons.io.FileUtils
import org.grapheco.pandadb.serializer.NodeSerializer
import org.grapheco.pandadb.store.meta.DBNameMap
import org.grapheco.pandadb.store.index.{IndexMetaStore, PandadbIndex}
import org.grapheco.pandadb.store.storage.{KeyValueDB, RocksDBStorage, RocksDBStorageTX}
import org.grapheco.pandadb.test.TestUtils
import org.junit.{After, Assert, Before, Test}

import java.io.File

class IndexMetaStoreTest {
  val outputRoot: String = s"${TestUtils.getModuleRootPath}/testOutput/indexStoreTest"
//  val outputRoot: String = "/home/wanghuajin/panda-test-data/ldbc1.db"
  var metaDB: RocksDBStorageTX = _
  var indexStore: IndexMetaStore = _

  val labelIds1: Array[Int] = Array(1, 2)
  val labelIds2: Array[Int] = Array(2)
  val props1: Map[Int, Any] = Map(1 -> 1l, 2 -> "bluejoe", 3 -> 1979.12, 4-> "cnic")
  val props2: Map[Int, Any] = Map(2 -> "Airzihao", 3 -> 1994.11, 4 -> "cnic")

  @Before
  def init(): Unit ={
    val file: File = new File(s"${outputRoot}")
    if (file.exists()) FileUtils.deleteDirectory(file)


    metaDB = RocksDBStorage.getTXDB(s"${outputRoot}/${DBNameMap.indexMetaDB}")
    indexStore = new IndexMetaStore(metaDB)
  }

  @After
  def close(): Unit = {
    metaDB.close()
    val file: File = new File(s"${outputRoot}")
    if (file.exists()) FileUtils.deleteDirectory(file)
  }

  @Test
  def createAndDeleteTest(): Unit = {
//    indexStore.allIndexes.
    val tx = indexStore.beginTransaction()
    tx.indexMetaStoreAPI.getAll().map{ index =>
      println(index)
    }
    tx.commit()
    tx.close()
//    Assert.assertFalse(nodeStore.allNodes().hasNext)
  }

  @Test
  def driverTest(): Unit = {
  }
}
