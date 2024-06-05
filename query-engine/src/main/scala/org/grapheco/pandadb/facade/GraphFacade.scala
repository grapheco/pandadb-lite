package org.grapheco.pandadb.facade

import org.grapheco.lynx.LynxResult
import org.grapheco.pandadb.store.blob.{BlobStoreAPI, BlobStoreTransactionAPI}
import org.grapheco.pandadb.store.index.{IndexAPI, IndexTransaction}
import org.grapheco.pandadb.store.meta.StatisticsStoreAPI
import org.grapheco.pandadb.store.node.{NodeStoreAPI, NodeStoreTransactionAPI}
import org.grapheco.pandadb.store.relationship.{RelationshipStoreAPI, RelationshipStoreTX}

import scala.concurrent.{Future, Await}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._

/**
 * @Author renhao
 * @Description:
 * @Data 2024/5/30 16:02
 * @Modified By:
 */
class GraphFacade(val nodeStoreAPI: NodeStoreAPI, val relationshipStoreAPI: RelationshipStoreAPI
                  , val blobStoreAPI: BlobStoreAPI, val indexAPI: IndexAPI
                  , val statisticsStoreAPI: StatisticsStoreAPI) extends GraphDatabaseService {

  override def executeQuery(cypher: String, params: Map[String, Any]): Unit = {
    val graphFacade: PandaTransaction = beginTransaction()
    try {
      graphFacade.executeQuery(cypher, params).cache()
    }catch {
      case e: Exception => {
        graphFacade.rollback()
        throw e
      }
    }finally {
      graphFacade.commit()
      graphFacade.close()
    }
  }

  override def executeQuery[T](cypher: String, f: LynxResult => T, params: Map[String, Any]): T = {
    val graphFacade: PandaTransaction = beginTransaction()
    try {
      f(graphFacade.executeQuery(cypher, params).cache())
    }catch {
      case e: Exception => {
        graphFacade.rollback()
        throw e
      }
    }finally {
      graphFacade.commit()
      graphFacade.close()
    }
  }

  override def executeQuery(cypher: String): Unit = {
    val graphFacade: PandaTransaction = beginTransaction()
    try {
      graphFacade.executeQuery(cypher).cache()
    }catch {
      case e: Exception => {
        graphFacade.rollback()
        throw e
      }
    }finally {
      graphFacade.commit()
      graphFacade.close()
    }
  }

  override def executeQuery[T](cypher: String, f: LynxResult => T): T = {
    val graphFacade: PandaTransaction = beginTransaction()
    try {
      f(graphFacade.executeQuery(cypher).cache())
    }catch {
      case e: Exception => {
        graphFacade.rollback()
        throw e
      }
    }finally {
      graphFacade.commit()
      graphFacade.close()
    }
  }

  private def withTimeout[T](duration: FiniteDuration)(block: => T): T = {
    val future = Future(block)
    try {
      Await.result(future, duration)
    } catch {
      case e: Exception => throw new RuntimeException("Operation timed out", e)
    }
  }

  override def executeQueryWithTimeOut(cypher: String, duration: FiniteDuration, params: Map[String, Any]): Unit = {
//    val timeoutDuration = 30.seconds
    withTimeout(duration){
      executeQuery(cypher, params)
    }
  }

  override def executeQueryWithTimeOut[T](cypher: String, f: LynxResult => T, duration: FiniteDuration, params: Map[String, Any]): T = {
    withTimeout[T](duration){
      executeQuery(cypher, f, params)
    }
  }

  override def executeQueryWithTimeOut(cypher: String, duration: FiniteDuration): Unit = withTimeout(duration){executeQuery(cypher)}

  override def executeQueryWithTimeOut[T](cypher: String, f: LynxResult => T, duration: FiniteDuration): T = withTimeout[T](duration){executeQuery(cypher, f)}

  override def beginTransaction(): PandaTransactionImpl = {
    val nodeStoreTX: NodeStoreTransactionAPI = nodeStoreAPI.beginTransaction()
    val relationStoreTX: RelationshipStoreTX = relationshipStoreAPI.beginTransaction()
    val indexTX: IndexTransaction = indexAPI.beginTransaction()
    val blobStore: BlobStoreTransactionAPI = blobStoreAPI.beginTransaction()
    val staticsStore: StatisticsStoreAPI = statisticsStoreAPI
    new PandaTransactionImpl(nodeStoreTX, relationStoreTX, blobStore, indexTX, staticsStore)
  }

  override def close(): Unit = {
    nodeStoreAPI.close()
    relationshipStoreAPI.close()
    blobStoreAPI.close()
    indexAPI.close()
    statisticsStoreAPI.flush()
    statisticsStoreAPI.close()
  }
}
