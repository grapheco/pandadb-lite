package org.grapheco.pandadb.client

import com.google.protobuf.ByteString
import org.grapheco.lynx.LynxResult
import org.grapheco.lynx.lynxrpc.LynxValueSerializer
import org.grapheco.pandadb.network.{PandaQueryServiceGrpc, Query}

import scala.collection.JavaConverters.asScalaIteratorConverter

/**
 * @Author renhao
 * @Description:
 * @Data 2024/7/8 16:36
 * @Modified By:
 */
class Transaction (txId: String, blockingStub: PandaQueryServiceGrpc.PandaQueryServiceBlockingStub){

  private val requestBuilder = Query.TransactionId.newBuilder()
  requestBuilder.setTxId(txId)
  private val request:Query.TransactionId = requestBuilder.build()
  def commit(): Unit = blockingStub.commit(request)

  def rollback(): Unit = blockingStub.rollback(request)

  def close(): Unit = blockingStub.close(request)

  def executeQuery(query: String, params: Map[String, Any] = Map.empty): LynxResult = {
    val queryRequestBuilder = Query.QueryRequestWithId.newBuilder()
    queryRequestBuilder.setStatement(query)
    queryRequestBuilder.setTxId(txId)
    val lynxSerializer: LynxValueSerializer = new LynxValueSerializer
    params.foreach(param => queryRequestBuilder.putParameters(param._1, ByteString.copyFrom(lynxSerializer.encodeAny(param._2))))
    val request: Query.QueryRequestWithId = queryRequestBuilder.build()
    val response: Iterator[Query.QueryResponse] = blockingStub.queryWithTransactionId(request).asScala
    ClientUtils.deQueryResponse(response)
  }
}

