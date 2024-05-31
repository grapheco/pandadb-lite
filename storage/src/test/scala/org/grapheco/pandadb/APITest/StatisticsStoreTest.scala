package org.grapheco.pandadb.APITest

import org.apache.commons.io.FileUtils
import org.grapheco.pandadb.APITest.RelationshipStoreAPITest.{nodeStore, relationshipStore}
import org.grapheco.pandadb.APITest.StatisticsStoreTest.statisticsStoreAPI
import org.grapheco.pandadb.store.meta.{DBNameMap, StatisticsStoreAPI}
import org.grapheco.pandadb.store.node.{NodeStoreAPI, NodeStoreTransactionAPI}
import org.grapheco.pandadb.store.relationship.{RelationshipStoreAPI, RelationshipStoreTX}
import org.grapheco.pandadb.store.storage.{KeyValueDB, RocksDBStorage}
import org.grapheco.pandadb.test.TestUtils
import org.junit.{After, AfterClass, Assert, Before, BeforeClass, Test}

import java.io.File
import scala.concurrent._
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration.Duration

/**
 * @Author renhao
 * @Description:
 * @Data 2024/5/31 16:49
 * @Modified By:
 */
object StatisticsStoreTest {

  val outputRoot: String = s"${TestUtils.getModuleRootPath}/testOutput/staticsTest"
  var metaDB: KeyValueDB = _
  var nodeStoreAPI: NodeStoreAPI = _

  var relationshipStoreAPI: RelationshipStoreAPI = _


  var statisticsStoreAPI: StatisticsStoreAPI = _

  @BeforeClass
  def onStart(): Unit = {
    val file: File = new File(s"${outputRoot}")
    if (file.exists()) FileUtils.deleteDirectory(file)

    metaDB = RocksDBStorage.getDB(s"${outputRoot}/${DBNameMap.nodeMetaDB}")
    nodeStoreAPI = new NodeStoreAPI(s"${outputRoot}/${DBNameMap.nodeDB}", "default",
      s"${outputRoot}/${DBNameMap.nodeLabelDB}", "default", metaDB)

    val relMetaDB = RocksDBStorage.getDB(s"${outputRoot}/${DBNameMap.relationMetaDB}")
    relationshipStoreAPI = new RelationshipStoreAPI(s"${outputRoot}/${DBNameMap.relationDB}", "default",
      s"${outputRoot}/${DBNameMap.inRelationDB}", "default", s"${outputRoot}/${DBNameMap.outRelationDB}", "default",
      s"${outputRoot}/${DBNameMap.relationLabelDB}", "default", relMetaDB)

    val statisticsDB = RocksDBStorage.getDB(s"${outputRoot}/${DBNameMap.statisticsDB}")
    statisticsStoreAPI = new StatisticsStoreAPI(statisticsDB, nodeStore = nodeStoreAPI, relationshipStore = relationshipStoreAPI)
  }
  @AfterClass
  def onClose(): Unit = {
    statisticsStoreAPI.close()
    nodeStoreAPI.close()
    relationshipStoreAPI.close()
    val file: File = new File(s"${outputRoot}")
    if (file.exists()) FileUtils.deleteDirectory(file)
  }
}

class StatisticsStoreTest {

  @After
  def cleanStore(): Unit = {
    statisticsStoreAPI.zero()
  }

  @Test
  def rollbackTest(): Unit = {
    val f1 = Future {
      val tx = statisticsStoreAPI.newTransaction()
      statisticsStoreAPI.increaseNodeCount(12L)
      Assert.assertTrue(statisticsStoreAPI.nodeCount == 11L)
      tx.rollback()
    }

    val f2 = Future {
      Thread.sleep(200)
      val tx = statisticsStoreAPI.newTransaction()
      statisticsStoreAPI.snapshot()
      Assert.assertTrue(statisticsStoreAPI.nodeCount == -1L)
      tx.commit()
    }

    Await.result(f1, Duration.Inf)
    Await.result(f2, Duration.Inf)
  }

  @Test
  def commitTest(): Unit = {
    val f1 = Future {
      val tx = statisticsStoreAPI.newTransaction()
      statisticsStoreAPI.increaseNodeCount(12L)
      Assert.assertTrue(statisticsStoreAPI.nodeCount == 11L)
      tx.commit()
    }
    val f2 = Future {
      Thread.sleep(200)
      val tx = statisticsStoreAPI.newTransaction()
      Assert.assertTrue(statisticsStoreAPI.nodeCount == 11L)
      tx.commit()
    }

    Await.result(f1, Duration.Inf)
    Await.result(f2, Duration.Inf)
  }

  @Test
  def dirtyReadAndIsolationTest(): Unit = {
    val f1 = Future {
      val tx = statisticsStoreAPI.newTransaction()
      statisticsStoreAPI.increaseRelationTypeCount(1, 12L)
      statisticsStoreAPI.snapshot()
      Assert.assertTrue(statisticsStoreAPI.getRelationTypeCountMap.get(1).get == 12L)
      tx.commit()
    }

    val f2 = Future {
      val tx = statisticsStoreAPI.newTransaction()
      statisticsStoreAPI.increaseRelationTypeCount(1, 5L)
      Assert.assertTrue(statisticsStoreAPI.getRelationTypeCountMap.get(1).get == 5L)
      Thread.sleep(600)
      tx.rollback()
    }

    val f3 = Future {
      Thread.sleep(300)
      val tx = statisticsStoreAPI.newTransaction()
      Assert.assertTrue(statisticsStoreAPI.getRelationTypeCountMap.get(1).get == 12L)
      tx.commit()
    }

    Await.result(f1, Duration.Inf)
    Await.result(f2, Duration.Inf)
    Await.result(f3, Duration.Inf)
  }

  @Test
  def concurrentTest(): Unit = {
    val f1 = Future {
      val tx = statisticsStoreAPI.newTransaction()
      statisticsStoreAPI.increaseNodeCount(12L)
      statisticsStoreAPI.snapshot
      Assert.assertTrue(statisticsStoreAPI.nodeCount == 11L)
      tx.commit()
    }

    val f2 = Future {
      val tx = statisticsStoreAPI.newTransaction()
      statisticsStoreAPI.increaseNodeCount(5L)
      statisticsStoreAPI.snapshot
      Assert.assertTrue(statisticsStoreAPI.nodeCount == 4L)
      tx.commit()
    }

    val f3 = Future {
      Thread.sleep(600)
      val tx = statisticsStoreAPI.newTransaction()
      statisticsStoreAPI.snapshot
      Assert.assertTrue(statisticsStoreAPI.nodeCount == 16L)
      tx.commit()
    }

    Await.result(f1, Duration.Inf)
    Await.result(f2, Duration.Inf)
    Await.result(f3, Duration.Inf)
  }
}
