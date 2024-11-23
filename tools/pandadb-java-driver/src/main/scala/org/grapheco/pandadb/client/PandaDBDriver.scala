package org.grapheco.pandadb.client

import io.grpc.StatusRuntimeException
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder
import org.apache.commons.codec.binary.Base64.encodeBase64String
import org.grapheco.pandadb.network.Query.{AuthRequest, HeartbeatRequest}
import org.grapheco.pandadb.network.PandaQueryServiceGrpc
import org.grapheco.pandadb.util.{Logging, ThreadPoolProvider}

import java.security.SecureRandom
import java.util.UUID
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 11:17 2022/4/2
 * @Modified By:
 */
class PandaDBDriver(host: String, port: Int, userName: String, password: String) extends AutoCloseable with Logging{

  private val channel = NettyChannelBuilder.forAddress(host, port)
    .maxInboundMessageSize(1024*1024*1024)
    .usePlaintext().build();
  private var blockingStub: PandaQueryServiceGrpc.PandaQueryServiceBlockingStub = PandaQueryServiceGrpc.newBlockingStub(channel)

  private val channelId = UUID.randomUUID().toString
  // Send heartbeat signal every 3 seconds
  private val sendInterval = 3

  try auth()
  catch {
    case e: StatusRuntimeException => if(e.getStatus.getCode == io.grpc.Status.UNAUTHENTICATED.getCode) {
      val msg = s"Driver authentication failed! Reason: ${e.getStatus.getDescription}"
      logger.error(msg)
      throw new Exception(msg)
    }
  }

  private val executor = ThreadPoolProvider.scheduledThreadExecutorService(1, Thread.MAX_PRIORITY)
  executor.scheduleAtFixedRate(new Runnable {
    override def run(): Unit = {
      try{
        val request = HeartbeatRequest.newBuilder().setChannelId(channelId).build()
        val response = blockingStub.sendHeartbeat(request)
        logger.trace(s"Heartbeat response: ${response.getMessage}")
      }catch {
        case _: Exception => logger.error("Lost contact with Pandadb Server")
      }
    }
  }, 0, sendInterval, TimeUnit.SECONDS)

  sys.addShutdownHook {
    shutdown()
  }

  def session(): Session = {
    new InternalSession(new NetworkSession(blockingStub, channelId))
  }
  def shutdown(): Unit = {
    executor.shutdown()
    channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
  }
  override def close(): Unit = {
    shutdown()
  }
  private def auth(): Unit = {
    val token = blockingStub.auth(AuthRequest.newBuilder().setUserName(userName).setPassword(password).build()).getToken
    if (token.isEmpty) {
      logger.error(s"username or password wrong!")
      throw new Exception("username or password wrong!")
    }
    blockingStub = blockingStub.withCallCredentials(new BearerToken(token))
  }

  def addUserDB(userName: String, passwd: String, defaultDBName: String) = {// todo move to server
    val salt = new SecureRandom().nextInt(1000)
    val messageDigest = java.security.MessageDigest.getInstance("MD5")
    val passwdMD = messageDigest.digest((passwd+salt).getBytes(java.nio.charset.StandardCharsets.UTF_8))
    val ses = session()
    val tx = session.beginTransaction()
    tx.executeQuery(s"Create (u:USER {name: '$userName', password: '${encodeBase64String(passwdMD)}', salt: '$salt'})")
    tx.executeQuery(s"Create (d:DB{name: '$defaultDBName'})")
    tx.executeQuery(s"Match (u:USER {name: '$userName'}), (d:DB{name:'$defaultDBName'}) Create (u)-[:OWN]->(d)")
    tx.commit()
    tx.close()
    ses.close()
  }

}
