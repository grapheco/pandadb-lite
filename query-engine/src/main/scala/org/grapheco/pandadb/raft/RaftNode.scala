package org.grapheco.pandadb.raft

import org.grapheco.pandadb.util.{Logging, SystemResourceMonitor, ThreadPoolProvider}
import org.rocksdb.RocksDBException

import scala.util.Random
import java.util.concurrent.{ScheduledExecutorService, TimeUnit}

/**
 * @Author renhao
 * @Description:
 * @Data 2024/9/23 16:10
 * @Modified By:
 */

class RaftNode(val id: String, val cluster: scala.collection.immutable.Map[String, RaftClient]) extends Logging{

  var currentTerm: Int = 0
  var votedFor: Option[String] = None
  var state: NodeState = Follower

  var followerTime: Long = System.currentTimeMillis()
  var isUpadate: Boolean = false

  private val scheduler: ScheduledExecutorService = ThreadPoolProvider.scheduledThreadExecutorService(2,Thread.MAX_PRIORITY)

  private val baseTimeout: Long = 1500
  private val electionTimeout: Long = baseTimeout + Random.nextInt(2000)
  private val heartbeatInterval: Long = 1000

  def startElection(): Unit = {
    state = Candidate
    currentTerm += 1
    votedFor = Some(id)
    logger.info(s"Node $id starts election for term $currentTerm")

    val votes = cluster.map(x=>x._2.requestVote(currentTerm, id))
    if(votes.toSeq.contains(3)){
      resetToFollower()
      Thread.sleep(1000)
      currentTerm -= 1
      logger.debug("")
    }else{
      val voteCount = votes.map(x=> if(x>0) true else false).count(identity)

      if (voteCount > cluster.size / 2) {
        state = Leader
        logger.info(s"Node $id became leader for term $currentTerm")
        sendHeartbeats()
      } else {
        logger.info(s"Node $id failed to become leader in term $currentTerm")
        resetToFollower()
      }
    }
  }

  private def resetToFollower(): Unit = {
    state = Follower
    votedFor = None
  }
  def sendHeartbeats(): Unit = {
    if (state == Leader) {
      cluster.foreach { node =>
        if (node._1 != id) {
          try{
            if(SystemResourceMonitor.checkSystemResources()){
              node._2.sentHeart(this)
            }else{
              resetToFollower()
              followerTime = System.currentTimeMillis()
            }
          }catch {
            case e: RocksDBException =>
              //降为follower 且不参加选举
              resetToFollower()
              followerTime = System.currentTimeMillis()
            case e: Exception =>
              logger.debug(e.getMessage)
              logger.info(s"${node._1} lost contact")
          }
        }
      }
    }
  }

  // 启动节点，启动心跳和选举定时器
  def start(): Unit = {
    logger.info(s"Node $id is starting in term $currentTerm as a $state")
    startElection()
    // 定时器：如果选举超时，发起选举
    scheduler.scheduleAtFixedRate(() => {
      val followerTimeOut = System.currentTimeMillis() - followerTime
      if ((followerTimeOut > 5000 && state == Follower) || state == Candidate) {
        logger.info(s"Node $id timed out in term $currentTerm, starting new election")
        startElection()
      }
    }, electionTimeout, electionTimeout, TimeUnit.MILLISECONDS)

    // 定时器：如果成为领导者，发送心跳
    scheduler.scheduleAtFixedRate(() => {
      if (state == Leader) {
        logger.info(s"Node $id is sending heartbeats")
        sendHeartbeats()
      }
    }, heartbeatInterval, heartbeatInterval, TimeUnit.MILLISECONDS)
  }

  // 关闭定时器
  def stop(): Unit = {
    scheduler.shutdown()
    cluster.foreach(_._2.close())
    logger.info(s"Node $id stopped")
  }
}

sealed trait NodeState
case object Follower extends NodeState
case object Candidate extends NodeState
case object Leader extends NodeState


