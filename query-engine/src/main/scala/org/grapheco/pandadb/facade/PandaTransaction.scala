package org.grapheco.pandadb.facade

import org.grapheco.pandadb.store.transaction.TransactionState.{STARTED, TransactionState}

/**
 * @Author renhao
 * @Description:
 * @Data 2024/5/30 11:11
 * @Modified By:
 */
abstract class PandaTransaction extends GraphService {

  private var state: TransactionState = STARTED

  def getState: TransactionState = state
  def setState(newState: TransactionState): Unit = state=newState
  def commit(): Unit
  def rollback(): Unit
  def terminate(): Unit
  def close(): Unit

}


