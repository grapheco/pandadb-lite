package org.grapheco.pandadb.client

import org.grapheco.lynx.LynxResult
import org.grapheco.pandadb.network.{PandaQueryServiceGrpc, Query}
import org.grapheco.pandadb.util.Logging

import java.util.concurrent.CompletableFuture.completedFuture
import java.util.concurrent.CompletionStage

/**
 * @Author renhao
 * @Description:
 * @Data 2024/8/6 11:07
 * @Modified By:
 */
class NetworkSession(blockingStub: PandaQueryServiceGrpc.PandaQueryServiceBlockingStub, channelId: String) extends Logging{

  private var transactionStage: CompletionStage[Transaction] = completedFuture(null)

  def runAsync(stat: String, params: Map[String, Any] = Map.empty[String, Any]): CompletionStage[LynxResult] = {
    transactionStage.thenCompose(tx => {
      if(tx == null) beginTransactionAsync() else transactionStage
    })
    transactionStage.thenCompose(tx => {
      try {
        completedFuture(query(tx, stat, params))
      } catch {
        case e: Exception => throw e
      }
    })
  }

  def beginTransactionAsync(): CompletionStage[Transaction] = {
    val newTransactionStage: CompletionStage[Transaction] = ensureNoOpenTxBeforeStartingTx.thenCompose(ignore => {
      completedFuture(beginTransaction())
    })
    val currentTransactionStage = transactionStage
    transactionStage = newTransactionStage.exceptionally(error => null)
      .thenCompose(tx => {
        if(tx == null) {
          currentTransactionStage
        }else{
          completedFuture(tx)
        }
      })
    newTransactionStage
  }

  def close(): CompletionStage[Unit] = {
    existingTransactionOrNull().thenCompose(tx => {
      if(tx != null && tx.isOpen){
        completedFuture(closeTx(tx))
      }else{
        completedFuture(null)
      }
    })
  }

  def closeTx(tx: Transaction): Unit = {
    val state = tx.getState
    state match {
      case TransactionState.STARTED => logger.debug("Transaction not initialized and forcibly closed")
      case TransactionState.AWAITING_PREPARE => logger.debug("The transaction is in progress and forcibly closed")
      case TransactionState.PREPARED => logger.debug("Transaction completed and forcibly closed")
      case TransactionState.AWAITING_COMMIT => logger.debug("Transaction not submitted and forcibly closed")
      case TransactionState.COMMITTED => logger.debug("The transaction has been committed and closed")
      case TransactionState.AWAITING_ROLLBACK=> logger.debug("The transaction is rolling back and forcibly closed")
      case TransactionState.ROLLEDBACK => logger.debug("The transaction has been rolled back and closed")
    }
    tx.commit() // TODO check TX state
    tx.close()
  }

  private def query(tx:Transaction, stat: String, params: Map[String, Any] = Map.empty[String, Any]): LynxResult = {
    try{
      val lynxResult = tx.executeQuery(stat, params)
      lynxResult
    }catch {
      case exception: Exception =>
        tx.rollback()
        throw exception
    }
  }

  private def beginTransaction(): Transaction = {
    val request = Query.HeartbeatRequest.newBuilder().setChannelId(channelId).build()
    val transactionId: Query.TransactionId = blockingStub.beginTransaction(request)
    val txId = transactionId.getTxId
    if(txId.isEmpty) throw new Exception("Transaction open failed!")
    new Transaction(txId, channelId, blockingStub)
  }

  private def ensureNoOpenTxBeforeRunningQuery(): CompletionStage[Void] = {
    ensureNoOpenTx("Queries cannot be run directly on a session with an open transaction; "
      + "either run from within the transaction or use a different session.")
  }

  private def ensureNoOpenTxBeforeStartingTx(): CompletionStage[Void] = {
    ensureNoOpenTx("You cannot begin a transaction on a session with an open transaction; "
      + "either run from within the transaction or use a different session.")
  }

  private def ensureNoOpenTx(errorMessage: String): CompletionStage[Void] = {
    existingTransactionOrNull.thenAccept(tx => {
      if(tx!=null && tx.isOpen){
          throw new TransactionNestingException(errorMessage)
      }
    })
  }

  private def existingTransactionOrNull(): CompletionStage[Transaction] = {
    transactionStage.thenApply(tx=> if(tx!=null) tx else null)
  }

}

class TransactionNestingException(msg: String) extends Exception(msg)
