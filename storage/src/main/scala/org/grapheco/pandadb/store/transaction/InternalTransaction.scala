package org.grapheco.pandadb.store.transaction
import org.grapheco.pandadb.store.transaction.TransactionState.{COMMITTED, PREPARED, STARTED, TransactionState}

/**
 * @Author renhao
 * @Description:
 * @Data 2024/5/22 17:02
 * @Modified By:
 */

abstract class InternalTransaction{
  private var state: TransactionState = STARTED

  def getState: TransactionState = state
  def setState(newState: TransactionState): Unit = state=newState
  def commit(): Unit
  def rollback(): Unit
  def close(): Unit
}

object TransactionState extends Enumeration {
  type TransactionState = Value
  val STARTED,AWAITING_PREPARE,PREPARED,AWAITING_COMMIT,COMMITTED,AWAITING_ROLLBACK,ROLLEDBACK,LOCKS_STOLEN = Value
}

class PandaIllegalStateException(message: String) extends  Exception (message)
