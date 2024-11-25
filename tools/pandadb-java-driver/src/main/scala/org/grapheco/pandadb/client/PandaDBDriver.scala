package org.grapheco.pandadb.client

import io.grpc.StatusRuntimeException
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder
import org.grapheco.pandadb.network.Query.{AuthRequest, HeartbeatRequest, createDBRequest, createUserRequest, grantPrivilegeRequest, revokePrivilegeRequest, UseDBRequest, listDBRequest, listDBResponse}
import org.grapheco.pandadb.network.PandaQueryServiceGrpc
import org.grapheco.pandadb.util.{Logging, ThreadPoolProvider}

import java.util.UUID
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

  def addUser(newUserName: String, passwd: String) = {
    if (userName != "system") throw new Exception("this function only permit the system user")
    val isSuccessful = blockingStub.createUser(createUserRequest.newBuilder().setUserName(newUserName).setPasswd(passwd).build()).getSuccess
    if(! isSuccessful) throw new Exception(s"user $newUserName cannot be created!")
    logger.info(s"user $newUserName has be created!")
  }

  def listDBs() = {
    blockingStub.listDB(listDBRequest.newBuilder().build()).getListMap
  }

  def addDB(dbName: String) = {
    val isSuccessful = blockingStub.createDB(createDBRequest.newBuilder().setDbName(dbName).build()).getSuccess
    if(! isSuccessful) throw new Exception(s"database $dbName has already existed!")
    logger.info(s"database $dbName has be created!")
  }

  @deprecated
  def addUserDB(newUserName: String, passwd: String, defaultDBName: String) = {
    addUser(newUserName, passwd)
    val pd = new PandaDBDriver(host, port, newUserName, passwd)
    pd.addDB(defaultDBName)
    pd.close()
  }

  def grantPrivilege(toUsername: String, dbName: String, privilege: String) = {
    val isSuccessful = blockingStub.grantPrivilege(grantPrivilegeRequest.newBuilder().setPrivilege(privilege).setDbName(dbName).setUserName(toUsername).build()).getSuccess
    if(! isSuccessful) throw new Exception(s"grant $privilege to user $toUsername on database $dbName has failed!")
    logger.info(s"$privilege on database $dbName has be granted to user $toUsername!")
  }

  def revokePrivilege(fromUsername: String, dbName: String, privilege: String) = {
    val isSuccessful = blockingStub.revokePrivilege(revokePrivilegeRequest.newBuilder().setPrivilege(privilege).setDbName(dbName).setUserName(fromUsername).build()).getSuccess
    if(! isSuccessful) throw new Exception(s"revoke $privilege from user $fromUsername on database $dbName has failed!")
    logger.info(s"$privilege on database $dbName has be revoked from user $fromUsername!")
  }

  def useDB(dbName: String) = {
    val pri = blockingStub.useDB(UseDBRequest.newBuilder().setDbName(dbName).build()).getPrivilege
    if(pri=="") throw new Exception(s"using database $dbName has failed!")
    logger.info(s"Using database $dbName!")
  }

  def shutdown(): Unit = {
    executor.shutdown()
    channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
  }
  override def close(): Unit = {
    shutdown()
  }
  private def auth(): Unit = {
    val token = blockingStub.auth(AuthRequest.newBuilder().setUserName(userName).setPassword(password).setChannelId(channelId).build()).getToken
    if (token.isEmpty) {
      logger.error(s"username or password wrong!")
      throw new Exception("username or password wrong!")
    }
    blockingStub = blockingStub.withCallCredentials(new BearerToken(token))
  }
}
