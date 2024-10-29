package org.grapheco.pandadb.raft

import scala.util.Random
import java.util.concurrent.{Executors, ScheduledExecutorService, TimeUnit}

/**
 * @Author renhao
 * @Description:
 * @Data 2024/9/23 16:10
 * @Modified By:
 */

// 定义节点状态
sealed trait NodeState
case object Follower extends NodeState
case object Candidate extends NodeState
case object Leader extends NodeState

// 定义日志条目
case class LogEntry(term: Int, command: String)

class RaftNode(val id: String, var cluster: List[RaftNode]) {
  var currentTerm: Int = 0
  var votedFor: Option[String] = None
  var log: List[LogEntry] = List()
  var state: NodeState = Follower

  // 定时器相关
  private val scheduler: ScheduledExecutorService = Executors.newScheduledThreadPool(1)

  // 选举超时，领导者发送心跳的间隔时间
  val electionTimeout: Long = Random.nextInt(3000) // 1.5秒到3秒
  val heartbeatInterval: Long = 1000 // 1秒发送一次心跳

  // 开始选举
  def startElection(): Unit = {
    state = Candidate
    currentTerm += 1
    votedFor = Some(id)
    println(s"Node $id starts election for term $currentTerm")

    val votes = cluster.map(_.requestVote(currentTerm, id))
    val voteCount = votes.count(identity)

    // 如果获得了多数票，成为领导者
    if (voteCount > cluster.size / 2) {
      state = Leader
      println(s"Node $id became leader for term $currentTerm")
      sendHeartbeats()
    } else {
      println(s"Node $id failed to become leader in term $currentTerm")
      resetToFollower()
    }
  }

  // 重置为 Follower
  private def resetToFollower(): Unit = {
    state = Follower
    votedFor = None
  }

  // 请求投票
  def requestVote(term: Int, candidateId: String): Boolean = {
    if (term > currentTerm) {
      currentTerm = term
      votedFor = Some(candidateId)
      println(s"Node $id voted for $candidateId in term $currentTerm")
      true
    } else if (term == currentTerm && votedFor.isEmpty) {
      votedFor = Some(candidateId)
      println(s"Node $id voted for $candidateId in term $currentTerm")
      true
    } else {
      println(s"Node $id rejected vote for $candidateId in term $currentTerm")
      false
    }
  }

  // 发送心跳
  def sendHeartbeats(): Unit = {
    if (state == Leader) {
      cluster.foreach { node =>
        if (node != this) {
          node.appendEntries(currentTerm, id, Nil)
        }
      }
    }
  }

  // 处理心跳（即 AppendEntries 请求）
  def appendEntries(term: Int, leaderId: String, entries: List[LogEntry]): Boolean = {
    if (term < currentTerm) {
      println(s"Node $id rejected heartbeats from leader $leaderId due to old term $term (currentTerm is $currentTerm)")
      return false
    }

    // 更新当前任期，并成为 Follower
    currentTerm = term
    state = Follower
    println(s"Node $id accepted heartbeats from leader $leaderId in term $currentTerm")
    true
  }

  // 启动节点，启动心跳和选举定时器
  def start(): Unit = {
    println(s"Node $id is starting in term $currentTerm as a $state")

    // 定时器：如果选举超时，发起选举
    scheduler.scheduleAtFixedRate(() => {
      if (state == Follower || state == Candidate) {
        println(s"Node $id timed out in term $currentTerm, starting new election")
        startElection()
      }
    }, electionTimeout, electionTimeout, TimeUnit.MILLISECONDS)

    // 定时器：如果成为领导者，发送心跳
    scheduler.scheduleAtFixedRate(() => {
      if (state == Leader) {
        println(s"Node $id is sending heartbeats")
        sendHeartbeats()
      }
    }, heartbeatInterval, heartbeatInterval, TimeUnit.MILLISECONDS)
  }

  // 关闭定时器
  def stop(): Unit = {
    scheduler.shutdown()
    println(s"Node $id stopped")
  }
}

// 模拟集群
object RaftClusterSimulation {
  def main(args: Array[String]): Unit = {
    // 初始化 3 个节点
    val node1 = new RaftNode("Node1", List())
    val node2 = new RaftNode("Node2", List())
    val node3 = new RaftNode("Node3", List())

    // 创建集群，将节点彼此关联
    val cluster = List(node1, node2, node3)
    node1.cluster = cluster
    node2.cluster = cluster
    node3.cluster = cluster

    // 启动所有节点
    node1.start()
    node2.start()
    node3.start()

    // 模拟运行一段时间后停止节点
    Thread.sleep(10000)
    node1.stop()
    node2.stop()
    node3.stop()
  }
}


