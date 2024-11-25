package org.grapheco.pandadb.server

import com.google.protobuf.ByteString
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
import io.grpc.netty.shaded.io.netty.buffer.ByteBuf
import io.grpc.stub.StreamObserver
import io.jsonwebtoken.{Jwts, SignatureAlgorithm}
import org.grapheco.lynx.LynxResult
import org.grapheco.lynx.lynxrpc.{LynxByteBufFactory, LynxValueDeserializer, LynxValueSerializer}
import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.composite.{LynxList, LynxMap}
import org.grapheco.pandadb.facade.{PandaTransaction, Privilege, SystemFacade}
import org.grapheco.pandadb.auth.AuthConstants
import org.grapheco.pandadb.network.Query.{AuthResponse, HeartbeatResponse, QueryResponse, TransactionId, UseDBResponse}
import org.grapheco.pandadb.network.{PandaQueryServiceGrpc, Query}
import org.grapheco.pandadb.util.{Logging, ThreadPoolProvider}

import java.util.UUID
import scala.collection.JavaConverters._
import scala.collection.concurrent.TrieMap
import java.util.concurrent._
import scala.concurrent.duration._
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts
import io.grpc.Server
import io.grpc.netty.shaded.io.netty.handler.ssl.{ClientAuth, SslContext, SslContextBuilder, SslProvider}
import org.grapheco.pandadb.PandaInstanceContext

import java.io.File


/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 15:35 2022/4/1
 * @Modified By:
 */
class PandaDBServer(bindPort: Int) extends Logging{
  private val _port: Int = bindPort
  private val executors = ThreadPoolProvider.cachedThreadPoolContext(7)
  private val _rpcServerBuilder: NettyServerBuilder = NettyServerBuilder.forPort(_port)
    .maxInboundMessageSize(1024 * 1024 * 1024)
    .addService(QueryServiceImpl)
    .executor(executors)
    .intercept(new AuthorizationServerInterceptor())  // add the JwtServerInterceptor
  private val sslCxtOption = getSSLContext

  private val _rpcServer: Server = {if (sslCxtOption.isEmpty) _rpcServerBuilder.build() else _rpcServerBuilder.sslContext(sslCxtOption.get).build()}

  def start(): Unit = {
    _rpcServer.start()
    logger.info(s"server enabled on 0.0.0.0:${_port}")
    logger.info("PandaDB server is started")
    Runtime.getRuntime.addShutdownHook(new Thread() {
      override def run(): Unit = {
        logger.info("stopping")
        SystemFacade.close()
        _rpcServer.shutdown()
        logger.info("PandaDB server is stopped")
      }
    })
    _rpcServer.awaitTermination()
  }

  def shutdown: Boolean = {
    // ToDo: Ensure the server is shutdown properly.
    logger.info("stopping")
    SystemFacade.close()
    _rpcServer.shutdown()
    executors.shutdown()
    logger.info("PandaDB server is stopped")
    true
  }

  private def getSSLContext: Option[SslContext] = {
    val privateKeyFilePath = PandaInstanceContext.getPrivateKeyFilePath
    if (privateKeyFilePath == null) return None
    val sslClientContextBuilder: SslContextBuilder = SslContextBuilder.forServer(new File(PandaInstanceContext.getCertChainFilePath), new File(privateKeyFilePath))
    val trustCertCollectionFilePath = PandaInstanceContext.getTrustCertCollectionFilePath
    if (trustCertCollectionFilePath.nonEmpty) {
      sslClientContextBuilder.trustManager(new File(trustCertCollectionFilePath))
      sslClientContextBuilder.clientAuth(ClientAuth.REQUIRE)
    }
    Some(GrpcSslContexts.configure(sslClientContextBuilder, SslProvider.OPENSSL).build())
  }

}

object QueryServiceImpl extends PandaQueryServiceGrpc.PandaQueryServiceImplBase with Logging {

  private val txMap: TrieMap[String, PandaTransaction] = new TrieMap[String, PandaTransaction]()
  private val lynxValueSerializer: LynxValueSerializer = new LynxValueSerializer
  private val lynxValueDerializer: LynxValueDeserializer = new LynxValueDeserializer

  private val activeClients = new ConcurrentHashMap[String, Long]()
  private val clientTxMap = new TrieMap[String, TrieMap[String, PandaTransaction]]()
  private val txThread = new TrieMap[String, TrieMap[Long, Thread]]()
  private val checkInterval = 5.seconds.toMillis
  private val timeout = 30.seconds.toMillis

  private val scheduler: ScheduledExecutorService = Executors.newScheduledThreadPool(1)
  scheduler.scheduleAtFixedRate(new Runnable { //TODO move to client
    override def run(): Unit = {
      val now = System.currentTimeMillis()
      activeClients.forEach((channelId, lastActive) => {
        if (now - lastActive > timeout) {
          activeClients.remove(channelId)
          clientTxMap.getOrElseUpdate(channelId, TrieMap.empty[String, PandaTransaction])
            .foreach(kv => {
              txThread.getOrElse(kv._1, TrieMap.empty[Long, Thread]).foreach(t => t._2.stop())
              kv._2.rollback()
              kv._2.close()
            })
          clientTxMap.remove(channelId)
          logger.debug(s"Client $channelId has been closed")
        }
      })
    }
  }, checkInterval, checkInterval, TimeUnit.MILLISECONDS)

  override def auth(request: Query.AuthRequest, responseObserver: StreamObserver[Query.AuthResponse]): Unit = {
    val name = request.getUserName
    val password = request.getPassword
    val channelId = request.getChannelId
    logger.info(s"Auth request for user $name")
    val isPass = SystemFacade.authenticateUser(name, password, channelId)
    logOperation("other", s"login ${if(isPass) "successfully" else "failed"} ")
    val token: String = if (isPass) {
      Jwts.builder.setSubject(s"$channelId,$name").signWith(SignatureAlgorithm.HS256, AuthConstants.JWT_SIGNING_KEY).compact
    } else {
      ""
    }
    val response = AuthResponse.newBuilder().setToken(token).build()
    responseObserver.onNext(response)
    responseObserver.onCompleted()
  }

  override def createDB(request: Query.createDBRequest, responseObserver: StreamObserver[Query.createDBResponse]): Unit = {
    val isSuccessful = SystemFacade.addDB(getUserName(), request.getDbName)
    logOperation("other", s"create db ${request.getDbName} ${if(isSuccessful) "successfully" else "failed"} ")
    val response = Query.createDBResponse.newBuilder().setSuccess(isSuccessful).build()
    responseObserver.onNext(response)
    responseObserver.onCompleted()
  }

  override def createUser(request: Query.createUserRequest, responseObserver: StreamObserver[Query.createUserResponse]): Unit = {
    val isSuccessful = getUserName() == "system" && SystemFacade.addUser(request.getUserName, request.getPasswd)
    logOperation("other", s"create user ${request.getUserName} ${if(isSuccessful) "successfully" else "failed"} ")
    val response = Query.createUserResponse.newBuilder().setSuccess(isSuccessful).build()
    responseObserver.onNext(response)
    responseObserver.onCompleted()
  }

  override def listDB(request: Query.listDBRequest, responseObserver: StreamObserver[Query.listDBResponse]): Unit = {
   val result =  SystemFacade.listUserDBs(getUserName()).map(p => p._1 -> p._2.toString).toMap.asJava
    val response = Query.listDBResponse.newBuilder().putAllList(result).build()
    responseObserver.onNext(response)
    responseObserver.onCompleted()

  }

  override def useDB(request: Query.UseDBRequest, responseObserver: StreamObserver[Query.UseDBResponse]): Unit = {
    val info = SystemFacade.useDB(getUserName(), request.getDbName, getChannelId())
    val pri =info.map(_._2.toString).getOrElse("")
    val response = UseDBResponse.newBuilder().setPrivilege(pri).build()
    logOperation("other", s"use db ${request.getDbName} ${if(pri.nonEmpty) "successfully" else "failed"} ")
    responseObserver.onNext(response)
    responseObserver.onCompleted()
  }

  override def grantPrivilege(request: Query.grantPrivilegeRequest, responseObserver: StreamObserver[Query.grantPrivilegeResponse]): Unit = {
    val pri = Privilege.withName(request.getPrivilege.toUpperCase)
    val isSuccessful = SystemFacade.grantPrivilege(getUserName(), request.getUserName, request.getDbName, Privilege.withName(request.getPrivilege.toUpperCase))
    logOperation("other", s"grant privilege $pri to ${request.getUserName} on db ${request.getDbName} ${if(isSuccessful) "successfully" else "failed"} ")
    val response = Query.grantPrivilegeResponse.newBuilder().setSuccess(isSuccessful).build()
    responseObserver.onNext(response)
    responseObserver.onCompleted()
  }

  override def revokePrivilege(request: Query.revokePrivilegeRequest, responseObserver: StreamObserver[Query.revokePrivilegeResponse]): Unit = {
    val pri = Privilege.withName(request.getPrivilege.toUpperCase)
    val isSuccessful = SystemFacade.revokePrivilege(getUserName(), request.getUserName, request.getDbName, pri)
    logOperation("other", s"revoke privilege $pri from ${request.getUserName} on db ${request.getDbName} ${if(isSuccessful) "successfully" else "failed"} ")
    val response = Query.revokePrivilegeResponse.newBuilder().setSuccess(isSuccessful).build()
    responseObserver.onNext(response)
    responseObserver.onCompleted()
  }

  override def query(request: Query.QueryRequest,
                     responseObserver: StreamObserver[Query.QueryResponse]): Unit = {
    logOperation("query", request.getStatement)
    try {
      val dbPri = getCurrentDBPrivilege
      if(dbPri.isEmpty) throw new Exception("no db can be used")
      val queryStat: String = request.getStatement
      if(isWrite(queryStat) && dbPri.get._2 > Privilege.RW) throw new Exception("operation need higher privilege")
      val paramsMap: java.util.Map[String, ByteString] = request.getParametersMap
      val params = paramsMap.asScala.map(x => (x._1, lynxValueDerializer.decodeAny(x._2.toByteArray))).toMap
      logger.debug(s"Execute Cypher $queryStat, input parameters $params")
      SystemFacade.getOrStartDBService(dbPri.get._1).executeQuery[Unit](queryStat, l => buildQueryResponseObserver(l, responseObserver), params)
    }catch {
      case e: Exception =>
        logger.error("Error occurred ", e)
        buildErrorQueryTXResponseObserver(e, responseObserver)
    }
  }

  override def queryWithJson(request: Query.JSQueryRequest, responseObserver: StreamObserver[Query.QueryJsonResponse]): Unit = ???

  override def sendHeartbeat(request: Query.HeartbeatRequest, responseObserver: StreamObserver[Query.HeartbeatResponse]): Unit = {
    val channelId = request.getChannelId
    activeClients.put(channelId, System.currentTimeMillis())
    val response = HeartbeatResponse.newBuilder().setMessage(1).build()
    responseObserver.onNext(response)
    responseObserver.onCompleted()
  }

  override def beginTransaction(request: Query.HeartbeatRequest, responseObserver: StreamObserver[Query.TransactionId]): Unit = {
    val channelId = request.getChannelId
    val db = getCurrentDb
    if (db.isEmpty) {
      responseObserver.onNext(TransactionId.newBuilder().setTxId("").build())
      responseObserver.onCompleted()
      return
    }
    val tx = getCurrentDb.get.beginTransaction()
    val uuid = UUID.randomUUID().toString
    txMap.put(uuid, tx)
    clientTxMap.getOrElseUpdate(channelId, TrieMap.empty[String, PandaTransaction]).put(uuid, tx)
    responseObserver.onNext(TransactionId.newBuilder().setTxId(uuid).build())
    responseObserver.onCompleted()
  }

  override def queryWithTransactionId(request: Query.QueryRequestWithId, responseObserver: StreamObserver[QueryResponse]): Unit = {
    logOperation("query", request.getStatement)
    val txId = request.getTxId
    val dbPri = getCurrentDBPrivilege
    val thread = new Thread(() => {
      try {
        if(dbPri.isEmpty) throw new Exception("no db can be used")
        val queryStat: String = request.getStatement
        if(isWrite(queryStat) && dbPri.get._2 > Privilege.RW) throw new Exception("operation need higher privilege")
        val paramsMap: java.util.Map[String, ByteString] = request.getParametersMap
        val params = paramsMap.asScala.map(x => (x._1, lynxValueDerializer.decodeAny(x._2.toByteArray))).toMap
        val pandaTransaction = txMap.getOrElse(txId, throw new Exception("this transaction failed to initialize or has already been closed"))
        logger.debug(s"Execute Cypher $queryStat, input parameters $params")
        val queryResult = pandaTransaction.executeQuery(queryStat, params)
        buildQueryResponseObserver(queryResult, responseObserver)
        }
      catch {
        case e: Exception =>
          logger.error("Error occurred ", e)
          buildErrorQueryTXResponseObserver(e, responseObserver)
      }
    })
    val threadId = thread.getId
    txThread.getOrElseUpdate(txId, TrieMap.empty[Long, Thread]).put(threadId, thread)
    thread.start()
    thread.join()
    txThread.get(txId).get.remove(threadId)
    thread.interrupt()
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
    logOperation("other", "java driver logout")
    val txId = request.getTxId
    txThread.getOrElse(txId, TrieMap.empty[Long, Thread]).foreach(kv => kv._2.interrupt())
    val channelId = request.getChannelId
    val pandaTransaction = txMap.getOrElse(txId, throw new Exception("this transaction failed to initialize or has already been closed"))
    pandaTransaction.close()
    txMap.remove(txId)
    clientTxMap.getOrElse(channelId, throw new Exception("the channel of this transaction has been closed")).remove(txId)
    val resp: Query.Empty = Query.Empty.newBuilder().build()
    responseObserver.onNext(resp)
    responseObserver.onCompleted()
  }

  private def buildErrorQueryTXResponseObserver(e: Exception, responseObserver: StreamObserver[QueryResponse]): Unit = {
    val byteBuf: ByteBuf = LynxByteBufFactory.getByteBuf
    val columnsBytes = LynxByteBufFactory.exportBuf(lynxValueSerializer.encodeLynxValue(byteBuf, LynxMap(Map.empty[String, LynxValue])))
    val resp: QueryResponse = QueryResponse.newBuilder().setResultInBytes(ByteString.copyFrom(columnsBytes)).build()
    responseObserver.onNext(resp)
    val errorMessage = if(e.getMessage!=null) e.getMessage else e.getCause.getMessage
    val errorBytes = LynxByteBufFactory.exportBuf(lynxValueSerializer.encodeLynxValue(byteBuf, LynxValue(errorMessage)))
    responseObserver.onNext(QueryResponse.newBuilder().setResultInBytes(ByteString.copyFrom(errorBytes)).build())
    responseObserver.onCompleted()
  }

  private def buildQueryResponseObserver(lynxResult: LynxResult, responseObserver: StreamObserver[Query.QueryResponse]): Unit = {
    val byteBuf: ByteBuf = LynxByteBufFactory.getByteBuf
    val columns = lynxResult.columns().zipWithIndex.toMap
    val columnsBytes = LynxByteBufFactory.exportBuf(lynxValueSerializer.encodeLynxValue(byteBuf, LynxMap(columns.map(kv => (kv._1, LynxValue(kv._2))))))
    byteBuf.clear()
    val resp: QueryResponse = QueryResponse.newBuilder().setResultInBytes(ByteString.copyFrom(columnsBytes)).build()
    val queryResultIter = lynxResult.records()
    if (!queryResultIter.hasNext) {
      // Have to mkString here, or the query would not be executed.
      logger.debug(s"Query result data is empty ${queryResultIter.mkString}")
    }
    responseObserver.onNext(resp)
    while (queryResultIter.hasNext) {
      //ToDo LynxRecord toMap() Confused key value correspondence
      val record = queryResultIter.next()
      val list = LynxList(record.values.toList)
      val rowInBytes: Array[Byte] =
        LynxByteBufFactory.exportBuf(lynxValueSerializer.encodeLynxValue(byteBuf, list))
      val resp: QueryResponse = QueryResponse.newBuilder().setResultInBytes(ByteString.copyFrom(rowInBytes)).build()
      responseObserver.onNext(resp)
      byteBuf.clear()
    }
    byteBuf.release()
    responseObserver.onCompleted()
  }

  private def getUserName() = {
    AuthConstants.USER_CONTEXT_KEY.get()
  }

  private def getChannelId() = {
    AuthConstants.CHANNEL_CONTEXT_KEY.get()
  }

  private def getCurrentDBPrivilege() = {
    val un = getUserName
    val cid = getChannelId
    SystemFacade.getUsingDb(un, None, cid)//todo use mem cache
  }

  private def getCurrentDb() = {
    getCurrentDBPrivilege.map(dbInfo => SystemFacade.getOrStartDBService(dbInfo._1))
  }

  private def logOperation(opType: String, action: String) = {
    SystemFacade.logOperation(getUserName(), AuthConstants.USER_IP_KEY.get(), opType, action)
  }

  private def isWrite(queryString: String): Boolean ={//TODO fastfood to formal
    Array("Create", "Delete", "Set", "Merge").exists(c => queryString.toUpperCase.contains(c.toUpperCase))
  }
}