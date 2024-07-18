package org.grapheco.pandadb.client

import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder
import io.grpc.netty.shaded.io.netty.buffer.ByteBuf
import org.grapheco.lynx.lynxrpc.{LynxByteBufFactory, LynxValueDeserializer, LynxValueSerializer}
import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.composite.LynxMap
import org.grapheco.pandadb.network.{PandaQueryServiceGrpc, Query}
import com.google.protobuf.ByteString
import org.grapheco.lynx.LynxResult
import org.grapheco.pandadb.util.Logging

import java.util.concurrent.TimeUnit
import scala.collection.JavaConverters._

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 11:17 2022/4/2
 * @Modified By:
 */
class PandaDBDriver(host: String, port: Int) extends Logging{

  private val channel = NettyChannelBuilder.forAddress(host, port).usePlaintext().build();
  private val blockingStub: PandaQueryServiceGrpc.PandaQueryServiceBlockingStub = PandaQueryServiceGrpc.newBlockingStub(channel)

  def query(stat: String, params: Map[String, Any] = Map.empty[String, Any]): LynxResult = {
    val lynxSerializer: LynxValueSerializer = new LynxValueSerializer
    val requestBuiler = Query.QueryRequest.newBuilder()
    requestBuiler.setStatement(stat)
    params.foreach(param => requestBuiler.putParameters(param._1, ByteString.copyFrom(lynxSerializer.encodeAny(param._2))))
    val request: Query.QueryRequest = requestBuiler.build()
    val response: Iterator[Query.QueryResponse] = blockingStub.query(request).asScala
    ClientUtils.deQueryResponse(response)
  }

  def beginTransaction(): Transaction = {
    val request = Query.Empty.newBuilder().build()
    val transactionId: Query.TransactionId = blockingStub.beginTransaction(request)
    val txId = transactionId.getTxId
    new Transaction(txId, blockingStub)
  }

  def queryJson(stat: String, params: Map[String, Any] = Map.empty[String, Any]): Iterator[String] = {
    val lynxSerializer: LynxValueSerializer = new LynxValueSerializer
    val requestBuiler = Query.JSQueryRequest.newBuilder()
    requestBuiler.setStatement(stat)
    params.foreach(param=> requestBuiler.putParameters(param._1, param._2.asInstanceOf[com.google.protobuf.Any]))
    val request: Query.JSQueryRequest = requestBuiler.build()
    val response: Iterator[Query.QueryJsonResponse] = blockingStub.queryWithJson(request).asScala
    response.map(res=>res.getResultInJson)
  }

  def shutdown(): Unit = {
    channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
  }

}
