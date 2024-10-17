package org.grapheco.pandadb.facade

import org.grapheco.lynx.LynxResult
import org.grapheco.pandadb.store.transaction.TransactionConfig

import scala.concurrent.duration.FiniteDuration

/**
 * @Author renhao
 * @Description:
 * @Data 2024/5/30 15:57
 * @Modified By:
 */
trait GraphDatabaseService {

  def executeQuery(cypher:String): Unit

  def executeQuery(cypher:String, params: Map[String, Any]): Unit

  def executeQuery[T](cypher:String, f:LynxResult => T): T

  def executeQuery[T](cypher:String, f:LynxResult => T, params: Map[String, Any]): T

  def executeQueryWithTimeOut(cypher:String, duration: FiniteDuration): Unit

  def executeQueryWithTimeOut(cypher:String, duration: FiniteDuration, params: Map[String, Any] = Map.empty[String, Any]): Unit

  def executeQueryWithTimeOut[T](cypher:String, f:LynxResult => T, duration: FiniteDuration): T

  def executeQueryWithTimeOut[T](cypher:String, f:LynxResult => T, duration: FiniteDuration, params: Map[String, Any]): T

  def beginTransaction(transactionConfig: TransactionConfig = TransactionConfig.builder().build()): PandaTransaction

  def close(): Unit

}
