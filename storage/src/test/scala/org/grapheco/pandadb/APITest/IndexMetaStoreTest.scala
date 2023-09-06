package org.grapheco.pandadb.APITest

import org.apache.commons.io.FileUtils
import org.grapheco.pandadb.serializer.NodeSerializer
import org.grapheco.pandadb.store.meta.DBNameMap
import org.grapheco.pandadb.store.index.{IndexMetaStore, PandadbIndex}
import org.grapheco.pandadb.store.storage.{KeyValueDB, RocksDBStorage}
import org.grapheco.pandadb.test.TestUtils
import org.junit.{After, Assert, Before, Test}

import java.io.File

class IndexMetaStoreTest {
  val outputRoot: String = s"${TestUtils.getModuleRootPath}/testOutput/indexStoreTest"
//  val outputRoot: String = "/home/wanghuajin/panda-test-data/ldbc1.db"
  var metaDB: KeyValueDB = _
  var indexStore: IndexMetaStore = _

  val labelIds1: Array[Int] = Array(1, 2)
  val labelIds2: Array[Int] = Array(2)
  val props1: Map[Int, Any] = Map(1 -> 1l, 2 -> "bluejoe", 3 -> 1979.12, 4-> "cnic")
  val props2: Map[Int, Any] = Map(2 -> "Airzihao", 3 -> 1994.11, 4 -> "cnic")
  val node1InBytes: Array[Byte] = NodeSerializer.encodeNodeWithProperties(1l, labelIds1, props1)
  val node2InBytes: Array[Byte] = NodeSerializer.encodeNodeWithProperties(2l, labelIds2, props2)

  @Before
  def init(): Unit ={
    val file: File = new File(s"${outputRoot}")
    if (file.exists()) FileUtils.deleteDirectory(file)


    metaDB = RocksDBStorage.getDB(s"${outputRoot}/${DBNameMap.nodeMetaDB}")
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
    indexStore.getAll().map{ index =>
      println(index)
    }
//    Assert.assertFalse(nodeStore.allNodes().hasNext)
  }

  @Test
  def driverTest(): Unit = {
  }
}
