package org.grapheco.pandadb.client

import io.grpc.Deadline
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder
import org.grapheco.pandadb.network.PandaRaftServiceGrpc
import org.grapheco.pandadb.network.Raft.{VoteRequest, VoteResponse}
import org.grapheco.pandadb.util.Logging

import java.util.concurrent.TimeUnit

class PandaDBHaDriver(hosts: String, port: Int, userName: String, password: String) extends AutoCloseable with Logging{

  var driver: PandaDBDriver = null
  private val hostArray = hosts.split(";")
  if(hostArray ==1) driver = new PandaDBDriver(hosts, port, userName, password)
  val m = hostArray.map(host => (host, findLeader(host))).toMap
  private val nodeStates = m.toSeq.filter(state => state._2 == 3)
  if(nodeStates.length == 1){
    driver = new PandaDBDriver(nodeStates(0)._1, port, userName, password)
  }else if(nodeStates.length > 1){
    throw new Exception("Brain fissure server abnormality")
  }else{
    throw new Exception("No Leader node found")
  }

  def session() :Session = driver.session()

  override def close(): Unit = {
    driver.close()
  }

  private def findLeader(raftHost: String): Int = {
    try{
      val channel = NettyChannelBuilder.forAddress(raftHost, 7601)
        .maxInboundMessageSize(1024*1024*1024)
        .usePlaintext().build();
      val blockingStub: PandaRaftServiceGrpc.PandaRaftServiceBlockingStub = PandaRaftServiceGrpc.newBlockingStub(channel)

      val voteRequestBuilder = VoteRequest.newBuilder()
      voteRequestBuilder.setTerm(0)
      voteRequestBuilder.setCandidateId("")
      val request = voteRequestBuilder.build()
      try{
        val response: VoteResponse = blockingStub.withDeadline(Deadline.after(2, TimeUnit.SECONDS)).requestVote(request)
        response.getBoolean
      }catch {
        case e: Exception =>
          logger.warn(e.getMessage)
          1
      }finally {
        channel.shutdown()
      }
    }

  }
}

