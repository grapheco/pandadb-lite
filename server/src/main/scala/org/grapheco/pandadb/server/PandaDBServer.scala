package org.grapheco.pandadb.server

import com.google.protobuf.ByteString
import io.grpc.Server
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
import io.grpc.netty.shaded.io.netty.buffer.ByteBuf
import io.grpc.stub.StreamObserver
import org.grapheco.lynx.LynxResult
import org.grapheco.lynx.lynxrpc.{LynxByteBufFactory, LynxValueDeserializer, LynxValueSerializer}
import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.composite.{LynxList, LynxMap}
import org.grapheco.pandadb.facade.{GraphDatabaseService, PandaTransaction}
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.network.Query.{HeartbeatResponse, QueryResponse, TransactionId}
import org.grapheco.pandadb.network.{PandaQueryServiceGrpc, Query}
import org.grapheco.pandadb.server.PandaDBServerUtil.lynxResultToJson
import org.grapheco.pandadb.util.Logging

import java.util.UUID
import scala.collection.JavaConverters._
import scala.collection.concurrent.TrieMap
import java.util.concurrent._
import scala.concurrent.duration._
/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 15:35 2022/4/1
 * @Modified By:
 */
class PandaDBServer(bindPort: Int, db: GraphDatabaseService) extends Logging{

  private val _port: Int = bindPort
  private val _queryServer = new QueryServiceImpl(db)
  private val _rpcServer: Server = NettyServerBuilder.forPort(_port)
    .maxInboundMessageSize(1024*1024*1024)
    .addService(_queryServer).build()

  def start(): Unit = {
    _rpcServer.start()
    logger.info(s"server enabled on 0.0.0.0:${PandaInstanceContext.getPort}")
    logger.info("PandaDB server is started")
    Runtime.getRuntime.addShutdownHook(new Thread() {
      override def run(): Unit = {
        logger.info("stopping")
        db.close()
        _rpcServer.shutdown()
        logger.info("PandaDB server is stopped")
      }
    })
    _rpcServer.awaitTermination()
  }

  def shutdown: Boolean = {
    // ToDo: Ensure the server is shutdown properly.
    logger.info("stopping")
    db.close()
    _rpcServer.shutdown()
    logger.info("PandaDB server is stopped")
    true
  }

}

class QueryServiceImpl(db: GraphDatabaseService) extends PandaQueryServiceGrpc.PandaQueryServiceImplBase with Logging {
  private val txMap: TrieMap[String, PandaTransaction] = new TrieMap[String, PandaTransaction]()
  private val lynxValueSerializer: LynxValueSerializer = new LynxValueSerializer
  private val byteBuf: ByteBuf = LynxByteBufFactory.getByteBuf
  private val lynxValueDerializer: LynxValueDeserializer = new LynxValueDeserializer

  private val activeClients = new ConcurrentHashMap[String, Long]()
  private val clientTxMap = new TrieMap[String, TrieMap[String, PandaTransaction]]()
  private val txThread = new TrieMap[String, TrieMap[Long, Thread]]()
  private val checkInterval = 5.seconds.toMillis
  private val timeout = 10.seconds.toMillis

  private def buildQueryJsonResponse(lynxResult: LynxResult, responseObserver: StreamObserver[Query.QueryJsonResponse]): Unit = {
    val jsonStr = lynxResultToJson(lynxResult).map(_.toString())
    jsonStr.foreach(str => {
      val resp: Query.QueryJsonResponse = Query.QueryJsonResponse.newBuilder().setResultInJson(str).build()
      responseObserver.onNext(resp)
    })
    responseObserver.onCompleted()
  }

  private def buildErrorQueryResponseObserver(e:Exception, responseObserver: StreamObserver[Query.QueryResponse]): Unit = {
    val columnsBytes = LynxByteBufFactory.exportBuf(lynxValueSerializer.encodeLynxValue(byteBuf,LynxMap(Map.empty[String,LynxValue])))
    val resp: QueryResponse = QueryResponse.newBuilder().setResultInBytes(ByteString.copyFrom(columnsBytes)).build()
    responseObserver.onNext(resp)
    val errorBytes = LynxByteBufFactory.exportBuf(lynxValueSerializer.encodeLynxValue(byteBuf, LynxValue(e.getMessage)))
    responseObserver.onNext(QueryResponse.newBuilder().setResultInBytes(ByteString.copyFrom(errorBytes)).build())
    responseObserver.onCompleted()
    throw e
  }

  private def buildQueryResponseObserver(lynxResult: LynxResult, responseObserver: StreamObserver[Query.QueryResponse]): Unit = {
    val columns = lynxResult.columns().zipWithIndex.toMap
    val columnsBytes = LynxByteBufFactory.exportBuf(lynxValueSerializer.encodeLynxValue(byteBuf, LynxMap(columns.map(kv=>(kv._1,LynxValue(kv._2))))))
    val resp: QueryResponse = QueryResponse.newBuilder().setResultInBytes(ByteString.copyFrom(columnsBytes)).build()
    responseObserver.onNext(resp)
    val queryResultIter = lynxResult.records()
    if(!queryResultIter.hasNext) {
      // Have to mkString here, or the query would not be executed.
      queryResultIter.mkString
      val bytes: Array[Byte] =
        LynxByteBufFactory.exportBuf(lynxValueSerializer.encodeLynxValue(byteBuf, LynxList(List.empty)))
      val resp: QueryResponse = QueryResponse.newBuilder().setResultInBytes(ByteString.copyFrom(bytes)).build()
      responseObserver.onNext(resp)
    }
    while (queryResultIter.hasNext) {
      //ToDo LynxRecord toMap() Confused key value correspondence
      val record = queryResultIter.next()
      val list = LynxList(record.values.toList)
      val rowInBytes: Array[Byte] =
        LynxByteBufFactory.exportBuf(lynxValueSerializer.encodeLynxValue(byteBuf, list))
      val resp: QueryResponse = QueryResponse.newBuilder().setResultInBytes(ByteString.copyFrom(rowInBytes)).build()
      responseObserver.onNext(resp)
    }
    responseObserver.onCompleted()
  }

  override def query(request: Query.QueryRequest,
                     responseObserver: StreamObserver[Query.QueryResponse]): Unit = {

    val queryStat: String = request.getStatement
    val paramsMap: java.util.Map[String, ByteString] = request.getParametersMap
    val params = paramsMap.asScala.map(x=>(x._1,lynxValueDerializer.decodeAny(x._2.toByteArray))).toMap
    logger.debug(s"Execute Cypher $queryStat, input parameters $params")
    db.executeQuery[Unit](queryStat, l=>buildQueryResponseObserver(l, responseObserver),params)
  }

  override def queryWithJson(request: Query.JSQueryRequest, responseObserver: StreamObserver[Query.QueryJsonResponse]): Unit = {
    val queryStat: String = request.getStatement
    val paramMap: scala.collection.mutable.Map[String, Any] = request.getParametersMap.asScala.map(kv=>(kv._1, kv._2.asInstanceOf[Any]))
    logger.debug(s"Execute Cypher $queryStat, input parameters $paramMap")
    db.executeQuery[Unit](queryStat,l=> buildQueryJsonResponse(l, responseObserver), paramMap.toMap)
  }

  private val scheduler = Executors.newScheduledThreadPool(1)
  scheduler.scheduleAtFixedRate(new Runnable {
    override def run(): Unit = {
      val now = System.currentTimeMillis()
      activeClients.forEach((channelId, lastActive) => {
        if (now - lastActive > timeout) {
          activeClients.remove(channelId)
          clientTxMap.getOrElseUpdate(channelId, TrieMap.empty[String, PandaTransaction])
            .foreach(kv=>{
              txThread.getOrElse(kv._1, TrieMap.empty[Long,Thread]).foreach(t=>t._2.stop())
              kv._2.rollback()
              kv._2.close()
            })
          clientTxMap.remove(channelId)
          logger.debug(s"Client $channelId has been closed")
        }
      })
    }
  }, checkInterval, checkInterval, TimeUnit.MILLISECONDS)

  override def sendHeartbeat(request: Query.HeartbeatRequest, responseObserver: StreamObserver[Query.HeartbeatResponse]): Unit = {
    val channelId = request.getChannelId
    activeClients.put(channelId, System.currentTimeMillis())
    val response = HeartbeatResponse.newBuilder().setMessage(1).build()
    responseObserver.onNext(response)
    responseObserver.onCompleted()
  }

  override def beginTransaction(request: Query.HeartbeatRequest, responseObserver: StreamObserver[Query.TransactionId]): Unit = {
    val channelId = request.getChannelId
    val tx = db.beginTransaction()
    val uuid = UUID.randomUUID().toString
    txMap.put(uuid, tx)
    clientTxMap.getOrElseUpdate(channelId, TrieMap.empty[String, PandaTransaction]).put(uuid, tx)
    val resp: TransactionId = TransactionId.newBuilder().setTxId(uuid).build()
    responseObserver.onNext(resp)
    responseObserver.onCompleted()
  }

  override def queryWithTransactionId(request: Query.QueryRequestWithId, responseObserver: StreamObserver[QueryResponse]): Unit = {
    val txId = request.getTxId
    val thread = new Thread(() =>{
      try{
        val queryStat = request.getStatement
        val paramsMap = request.getParametersMap
        val params = paramsMap.asScala.map(x=>(x._1,lynxValueDerializer.decodeAny(x._2.toByteArray))).toMap
        val pandaTransaction = txMap.getOrElse(txId, throw new Exception("this transaction failed to initialize or has already been closed"))
        logger.debug(s"Execute Cypher $queryStat, input parameters $params")
        val queryResult = pandaTransaction.executeQuery(queryStat, params)
        buildQueryResponseObserver(queryResult, responseObserver)
      }catch {
        case e: Exception => buildErrorQueryResponseObserver(e, responseObserver)
      }
    })
    val threadId = thread.getId
    txThread.getOrElseUpdate(txId, TrieMap.empty[Long,Thread]).put(threadId, thread)
    thread.start()
    thread.join()
    txThread.get(txId).get.remove(threadId)
  }

  override def commit(request: TransactionId, responseObserver: StreamObserver[Query.Empty]): Unit = {
    val txId = request.getTxId
    val pandaTransaction = txMap.getOrElse(txId, throw new Exception("this transaction failed to initialize or has already been closed"))
    pandaTransaction.commit()
    val resp: Query.Empty = Query.Empty.newBuilder().build()
    responseObserver.onNext(resp)
    responseObserver.onCompleted()
  }

  override def rollback(request: TransactionId, responseObserver: StreamObserver[Query.Empty]): Unit = {
    val txId = request.getTxId
    val pandaTransaction = txMap.getOrElse(txId, throw new Exception("this transaction failed to initialize or has already been closed"))
    pandaTransaction.rollback()
    val resp: Query.Empty = Query.Empty.newBuilder().build()
    responseObserver.onNext(resp)
    responseObserver.onCompleted()
  }
  override def close(request: Query.TransactionCloseRequest, responseObserver: StreamObserver[Query.Empty]): Unit = {
    val txId = request.getTxId
    txThread.getOrElse(txId, TrieMap.empty[Long,Thread]).foreach(kv=>kv._2.interrupt())
    val channelId = request.getChannelId
    val pandaTransaction = txMap.getOrElse(txId, throw new Exception("this transaction failed to initialize or has already been closed"))
    pandaTransaction.close()
    txMap.remove(txId)
    clientTxMap.getOrElse(channelId, throw new Exception("the channel of this transaction has been closed")).remove(txId)
    val resp: Query.Empty = Query.Empty.newBuilder().build()
    responseObserver.onNext(resp)
    responseObserver.onCompleted()
  }
}
