package org.grapheco.pandadb.client

import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder
import org.grapheco.pandadb.network.Query.{AuthRequest, HeartbeatRequest}
import org.grapheco.pandadb.network.PandaQueryServiceGrpc
import org.grapheco.pandadb.util.Logging

import java.util.UUID
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 11:17 2022/4/2
 * @Modified By:
 */
class PandaDBDriver(host: String, port: Int, token: String = null) extends Logging{

  private val channel = NettyChannelBuilder.forAddress(host, port)
    .maxInboundMessageSize(1024*1024*1024)
    .usePlaintext().build();
  private var blockingStub: PandaQueryServiceGrpc.PandaQueryServiceBlockingStub = PandaQueryServiceGrpc.newBlockingStub(channel)
  if (token != null) blockingStub = blockingStub.withCallCredentials(new BearerToken(token))

  private val channelId = UUID.randomUUID().toString
  // Send heartbeat signal every 3 seconds
  private val sendInterval = 3

  def session(): Session = {
//    val request = AuthRequest.newBuilder().setName("Test User").build()
//    val authResult = blockingStub.auth(request)
//    logger.info(authResult.getGreeting)
    new InternalSession(new NetworkSession(blockingStub, channelId))
  }
  private val executor = Executors.newSingleThreadScheduledExecutor()
  executor.scheduleAtFixedRate(new Runnable {
    override def run(): Unit = {
      try{
        val request = HeartbeatRequest.newBuilder().setChannelId(channelId).build()
        val response = blockingStub.sendHeartbeat(request)
        logger.trace(s"Heartbeat response: ${response.getMessage}")
      }catch {
        case e: Exception => logger.error("Lost contact with Pandadb Server")
      }
    }
  }, 0, sendInterval, TimeUnit.SECONDS)

  sys.addShutdownHook {
    shutdown()
  }
  def shutdown(): Unit = {
    executor.shutdown()
    channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
  }

}
