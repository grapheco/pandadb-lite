package org.grapheco.pandadb.facade

import org.grapheco.lynx.LynxResult
import org.grapheco.pandadb.store.index.{IndexAPI, IndexTransaction}
import org.grapheco.pandadb.store.meta.StatisticsStoreAPI
import org.grapheco.pandadb.store.node.{NodeStoreAPI, NodeStoreTransactionAPI}
import org.grapheco.pandadb.store.relationship.{RelationshipStoreAPI, RelationshipStoreTX}
import org.grapheco.pandadb.store.transaction.TransactionConfig

import scala.concurrent.{Await, Future}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._

/**
 * @Author renhao
 * @Description:
 * @Data 2024/5/30 16:02
 * @Modified By:
 */
class GraphFacade(val name: String, val nodeStoreAPI: NodeStoreAPI, val relationshipStoreAPI: RelationshipStoreAPI
                  , val indexAPI: IndexAPI
                  , val statisticsStoreAPI: StatisticsStoreAPI) extends GraphDatabaseService {

  override def executeQuery(cypher: String, params: Map[String, Any]): Unit = {
    val tx: PandaTransaction = beginTransaction()
    try {
      tx.executeQuery(cypher, params)
      tx.commit()
    }catch {
      case e: Exception => {
        tx.rollback()
        throw e
      }
    }finally {
      tx.close()
    }
  }

  override def executeQuery[T](cypher: String, f: LynxResult => T, params: Map[String, Any]): T = {
    val tx: PandaTransaction = beginTransaction()
    try {
      val result = f(tx.executeQuery(cypher, params))
      tx.commit()
      result
    }catch {
      case e: Exception => {
        tx.rollback()
        throw e
      }
    }finally {
      tx.close()
    }
  }

  override def executeQuery(cypher: String): Unit = {
    val tx: PandaTransaction = beginTransaction()
    try {
      tx.executeQuery(cypher)
      tx.commit()
    }catch {
      case e: Exception => {
        tx.rollback()
        throw e
      }
    }finally {
      tx.close()
    }
  }

  override def executeQuery[T](cypher: String, f: LynxResult => T): T = {
    val tx: PandaTransaction = beginTransaction()
    try {
      val result = f(tx.executeQuery(cypher))
      tx.commit()
      result
    }catch {
      case e: Exception => {
        tx.rollback()
        throw e
      }
    }finally {
      tx.close()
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

  override def beginTransaction(transactionConfig: TransactionConfig = TransactionConfig.builder().build()): PandaTransaction = {
    val nodeStoreTX: NodeStoreTransactionAPI = nodeStoreAPI.beginTransaction(transactionConfig)
    val relationStoreTX: RelationshipStoreTX = relationshipStoreAPI.beginTransaction(transactionConfig)
    val indexTX: IndexTransaction = indexAPI.beginTransaction(transactionConfig)
    val staticsStore = statisticsStoreAPI.newTransaction()
    new PandaTransactionImpl(name, nodeStoreTX, relationStoreTX, indexTX, staticsStore)
  }

  override def close(): Unit = {
    nodeStoreAPI.close()
    relationshipStoreAPI.close()
    indexAPI.close()
    statisticsStoreAPI.close()
  }
}
