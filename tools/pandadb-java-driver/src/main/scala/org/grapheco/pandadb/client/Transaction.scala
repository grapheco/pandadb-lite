package org.grapheco.pandadb.client

import com.google.protobuf.ByteString
import org.grapheco.lynx.LynxResult
import org.grapheco.lynx.lynxrpc.LynxValueSerializer
import org.grapheco.pandadb.client.TransactionState.{PREPARED, STARTED, TransactionState}
import org.grapheco.pandadb.network.{PandaQueryServiceGrpc, Query}

import scala.collection.JavaConverters.asScalaIteratorConverter

/**
 * @Author renhao
 * @Description:
 * @Data 2024/7/8 16:36
 * @Modified By:
 */
class Transaction (txId: String, channelId: String,blockingStub: PandaQueryServiceGrpc.PandaQueryServiceBlockingStub){

  private var state: TransactionState = STARTED
  private var isOwningHandle: Boolean = true

  def getState: TransactionState = state
  def setState(newState: TransactionState): Unit = state=newState

  private val requestBuilder = Query.TransactionId.newBuilder()
  requestBuilder.setTxId(txId)
  private val request:Query.TransactionId = requestBuilder.build()
  private val closeRequestBuilser = Query.TransactionCloseRequest.newBuilder()
  closeRequestBuilser.setTxId(txId)
  closeRequestBuilser.setChannelId(channelId)
  private val closeRequest = closeRequestBuilser.build()
  def commit(): Unit = {
    setState(TransactionState.AWAITING_COMMIT)
    blockingStub.commit(request)
    setState(TransactionState.COMMITTED)
  }
  def rollback(): Unit = {
    setState(TransactionState.AWAITING_ROLLBACK)
    blockingStub.rollback(request)
    setState(TransactionState.ROLLEDBACK)
  }

  def isOpen = isOwningHandle

  def close(): Unit = {
    blockingStub.close(closeRequest)
    isOwningHandle = false
  }

  def executeQuery(query: String, params: Map[String, Any] = Map.empty): LynxResult = {
    setState(TransactionState.AWAITING_PREPARE)
    val queryRequestBuilder = Query.QueryRequestWithId.newBuilder()
    queryRequestBuilder.setStatement(query)
    queryRequestBuilder.setTxId(txId)
    val lynxSerializer: LynxValueSerializer = new LynxValueSerializer
    params.foreach(param => queryRequestBuilder.putParameters(param._1, ByteString.copyFrom(lynxSerializer.encodeAny(param._2))))
    val request: Query.QueryRequestWithId = queryRequestBuilder.build()
    val response: Iterator[Query.QueryResponse] = blockingStub.queryWithTransactionId(request).asScala
    val result = ClientUtils.deQueryResponse(response)
    setState(TransactionState.PREPARED)
    result
  }

  def run(query: String, params: java.util.HashMap[String, Object]): LynxResult = {
    setState(TransactionState.AWAITING_PREPARE)
    val queryRequestBuilder = Query.QueryRequestWithId.newBuilder()
    queryRequestBuilder.setStatement(query)
    queryRequestBuilder.setTxId(txId)
    val lynxSerializer: LynxValueSerializer = new LynxValueSerializer
    params.forEach((key, value) => queryRequestBuilder.putParameters(key, ByteString.copyFrom(lynxSerializer.encodeAny(value))))
    val request: Query.QueryRequestWithId = queryRequestBuilder.build()
    val response: Iterator[Query.QueryResponse] = blockingStub.queryWithTransactionId(request).asScala
    val result = ClientUtils.deQueryResponse(response)
    setState(TransactionState.PREPARED)
    result
  }
}

object TransactionState extends Enumeration {
  type TransactionState = Value
  val STARTED,AWAITING_PREPARE,PREPARED,AWAITING_COMMIT,COMMITTED,AWAITING_ROLLBACK,ROLLEDBACK,LOCKS_STOLEN = Value
}

