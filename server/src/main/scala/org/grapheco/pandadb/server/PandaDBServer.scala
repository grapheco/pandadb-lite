package org.grapheco.pandadb.server

import com.google.protobuf.ByteString
import io.grpc.Server
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
import io.grpc.netty.shaded.io.netty.buffer.ByteBuf
import io.grpc.stub.StreamObserver
import org.grapheco.lynx.lynxrpc.{LynxByteBufFactory, LynxValueSerializer}
import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.composite.LynxMap
import org.grapheco.lynx.types.property.{LynxInteger, LynxString}
import org.grapheco.pandadb.GraphDatabaseBuilder
import org.grapheco.pandadb.facade.GraphFacade
import org.grapheco.pandadb.network.Query.QueryResponse
import org.grapheco.pandadb.network.{PandaQueryServiceGrpc, Query}
import org.grapheco.pandadb.store.meta.Statistics

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 15:35 2022/4/1
 * @Modified By:
 */
class PandaDBServer(bindPort: Int, dbPath: String) extends {

  private val _port: Int = bindPort
  private val _rpcServer: Server = NettyServerBuilder.forPort(_port).addService(new QueryServiceImpl(dbPath)).build()

  def start(): Unit = {
    _rpcServer.start()
    Runtime.getRuntime.addShutdownHook(new Thread() {
      override def run(): Unit = {
        _rpcServer.shutdown()
      }
    })
    _rpcServer.awaitTermination()
  }

  def shutdown: Boolean = {
    // ToDo: Ensure the server is shutdown properly.
    _rpcServer.shutdown()
    true
  }

}

class QueryServiceImpl(dbPath: String) extends PandaQueryServiceGrpc.PandaQueryServiceImplBase {
  val db: GraphFacade = GraphDatabaseBuilder.newEmbeddedDatabase(dbPath)
  override def query(request: Query.QueryRequest,
                     responseObserver: StreamObserver[Query.QueryResponse]): Unit = {
    val lynxValueSerializer: LynxValueSerializer = new LynxValueSerializer
    val byteBuf: ByteBuf = LynxByteBufFactory.getByteBuf
    val queryStat: String = request.getStatement
    val queryResultIter = db.cypher(queryStat).records()
    if(!queryResultIter.hasNext) {
      // Have to mkString here, or the query would not be executed.
      queryResultIter.mkString
      val bytes: Array[Byte] = LynxByteBufFactory.exportBuf(lynxValueSerializer.encodeLynxValue(byteBuf, LynxMap(Map("" -> LynxString("")))))
      val resp: QueryResponse = QueryResponse.newBuilder().setResultInBytes(ByteString.copyFrom(bytes)).build()
      responseObserver.onNext(resp)
    }
    while (queryResultIter.hasNext) {
      val rowInBytes: Array[Byte] =
        LynxByteBufFactory.exportBuf(lynxValueSerializer.encodeLynxValue(byteBuf, LynxMap(queryResultIter.next().toMap)))
      val resp: QueryResponse = QueryResponse.newBuilder().setResultInBytes(ByteString.copyFrom(rowInBytes)).build()
      responseObserver.onNext(resp)
    }
    responseObserver.onCompleted()
  }

  override def queryStatistics(request: Query.QueryStatisticsRequest, responseObserver: StreamObserver[QueryResponse]): Unit = {
    val statistics: Statistics = db.getStatistics
    statistics.init()
    val nodeCount: LynxInteger = LynxInteger(statistics.nodeCount)
    val relationshipCount: LynxInteger = LynxInteger(statistics.relationCount)
    val nodeCountByLabel: Map[String, LynxInteger] = statistics.getNodeLabelCountMap.map{
      case (nodeLabelId: Int, count: Long) => (db.nodeLabelIdToName(nodeLabelId), LynxInteger(count))
    }
    val relationCountByType: Map[String, LynxInteger] = statistics.getRelationTypeCountMap.map{
      case (relationTypeId: Int, count: Long) => (db.relTypeIdToName(relationTypeId), LynxInteger(count))
    }
    val resultMap: Map[String, LynxValue] = Map(
      "nodeCount" -> nodeCount,
      "relationshipCount" -> relationshipCount,
      "nodeCountByLabel" -> LynxMap(nodeCountByLabel),
      "relationshipCountByType" -> LynxMap(relationCountByType)
    )

    val byteBuf: ByteBuf = LynxByteBufFactory.getByteBuf
    val lynxValueSerializer: LynxValueSerializer = new LynxValueSerializer
    val bytes: Array[Byte] = LynxByteBufFactory.exportBuf(lynxValueSerializer.encodeLynxValue(byteBuf, LynxMap(resultMap)))
    val resp: QueryResponse = QueryResponse.newBuilder().setResultInBytes(ByteString.copyFrom(bytes)).build()
    responseObserver.onNext(resp)
    responseObserver.onCompleted()
  }
}
