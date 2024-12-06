package org.grapheco.pandadb.raft

import com.google.protobuf.ByteString
import io.grpc.stub.StreamObserver
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.facade.{GraphFacade, SystemFacade}
import org.grapheco.pandadb.network.Raft.{HeartResponse, VoteResponse}
import org.grapheco.pandadb.network.{PandaRaftServiceGrpc, Raft}
import org.grapheco.pandadb.store.storage.{RocksDBStorage, RocksDBStorageTX}
import org.grapheco.pandadb.util.Logging
import org.rocksdb.TransactionLogIterator

import scala.concurrent._
import scala.concurrent.ExecutionContext.Implicits.global
import scala.util.{Failure, Success}

/**
 * @Author renhao
 * @Description:
 * @Data 2024/11/8 16:33
 * @Modified By:
 */

case class DBSeqNumbers(nodeDBSeq:Long, nodeLabelDBSeq:Long, nodeMetaDBSeq: Long, relationDBSeq: Long
                        , inRelationDBSeq: Long, outRelationDBSeq: Long, relationTypeDBSeq: Long
                        , relMetaDBSeq: Long, indexDBSeq: Long, indexMetaSeq: Long, statisticsDBSeq: Long){
  def setCurrentSeqNum(embeddedDB: GraphFacade): Unit = {
    val indexMapDB = embeddedDB.indexAPI.getDBS()
    indexMapDB.get("indexDB").get.setCurrentSeqNumber(indexDBSeq+1)
    indexMapDB.get("indexMetaDB").get.setCurrentSeqNumber(indexMetaSeq+1)

    embeddedDB.nodeStoreAPI.getNodeMetaDB.setCurrentSeqNumber(nodeMetaDBSeq+1)
    val nodeDBMap = embeddedDB.nodeStoreAPI.getDBs()
    nodeDBMap.get("nodeDB").get.setCurrentSeqNumber(nodeDBSeq+1)
    nodeDBMap.get("nodeLabelDB").get.setCurrentSeqNumber(nodeLabelDBSeq+1)

    embeddedDB.relationshipStoreAPI.getMetaDB.setCurrentSeqNumber(relMetaDBSeq+1)
    val relDBMap = embeddedDB.relationshipStoreAPI.getDBs
    relDBMap.get("relationDB").get.setCurrentSeqNumber(relationDBSeq + 1)
    relDBMap.get("inRelationDB").get.setCurrentSeqNumber(inRelationDBSeq + 1)
    relDBMap.get("outRelationDB").get.setCurrentSeqNumber(outRelationDBSeq + 1)
    relDBMap.get("relationTypeDB").get.setCurrentSeqNumber(relationTypeDBSeq + 1)

    embeddedDB.statisticsStoreAPI.db.setCurrentSeqNumber(statisticsDBSeq + 1)
  }
}

object RaftServiceImpl extends PandaRaftServiceGrpc.PandaRaftServiceImplBase with Logging {

  private val ips = PandaInstanceContext.getHaNodes().split(";")
  private val haPort = PandaInstanceContext.getHaPort
  private val mapClient = scala.collection.mutable.Map[String, RaftClient]()
  ips.foreach(ip => mapClient.put(ip, new RaftClient(ip, haPort)))
  //TODO Obtain the local IP address
  val raftNode = new RaftNode(ips(0), mapClient.toMap)

  //follower leader
  override def requestVote(request: Raft.VoteRequest, responseObserver: StreamObserver[Raft.VoteResponse]): Unit = {
    val term = request.getTerm
    val candidateId = request.getCandidateId
    var result = 1
    if(raftNode.state == Leader){
      result = 3
    }else if (term > raftNode.currentTerm) {
      raftNode.currentTerm = term
      raftNode.votedFor = Some(candidateId)
      println(s"Node ${raftNode.id} voted for $candidateId in term ${raftNode.currentTerm}")
      result = 1
    } else if (term == raftNode.currentTerm && raftNode.votedFor.isEmpty) {
      raftNode.votedFor = Some(candidateId)
      println(s"Node ${raftNode.id}  voted for $candidateId in term ${raftNode.currentTerm}")
      result = 1
    } else {
      println(s"Node ${raftNode.id}  rejected vote for $candidateId in term ${raftNode.currentTerm}")
      result = 0
    }
    responseObserver.onNext(VoteResponse.newBuilder().setBoolean(result).build())
    responseObserver.onCompleted()
  }

  //follower
  override def getHeart(request: Raft.HeartRequest, responseObserver: StreamObserver[Raft.HeartResponse]): Unit = {
    //leader alive
    raftNode.followerTime = System.currentTimeMillis()
    if(!raftNode.isUpadate){
      // leader SeqNumbers
      val dBSeqNumbers = DBSeqNumbers(request.getNodeDBSeq, request.getNodeLabelDBSeq, request.getNodeMetaDbSeq, request.getRelationDBSeq,
        request.getInRelationDBSeq, request.getOutRelationDBSeq, request.getRelationTypeDBSeq,
        request.getRelMetaDBSeq, request.getIndexDBSeq, request.getIndexMetaSeq, request.getStatisticsDBSeq)
      val embeddedDB = SystemFacade.getOrStartDBService("default").asInstanceOf[GraphFacade]

      val candidateId = request.getCandidateId
      val leaderClient = raftNode.cluster.get(candidateId).get

      if(isUpdate(embeddedDB, dBSeqNumbers)){
        raftNode.isUpadate = true
        val f1 = Future{
          leaderClient.updateData()
        }
        f1.onComplete {
          case Success(_) => raftNode.isUpadate = false
            logger.info(s"follower ${raftNode.id} data update completed ")
          case Failure(exception) => throw exception
            logger.error(s"follower ${raftNode.id} data update failed with exception: $exception")
        }
      }
    }
    responseObserver.onNext(HeartResponse.newBuilder().setRes(1).build())
    responseObserver.onCompleted()
  }

  //follower
  def isUpdate(embeddedDB:GraphFacade, dBSeqNumbers: DBSeqNumbers): Boolean = {
    val nodeMapDBs = embeddedDB.nodeStoreAPI.getDBs()
    val nodeMetaDB = embeddedDB.nodeStoreAPI.getNodeMetaDB
    val relMapDBs = embeddedDB.relationshipStoreAPI.getDBs
    val relMetaDB = embeddedDB.relationshipStoreAPI.getMetaDB
    val indexDBs = embeddedDB.indexAPI.getDBS()
    val statisticsDB = embeddedDB.statisticsStoreAPI.db

    if(statisticsDB.getLatestSequenceNumber > dBSeqNumbers.statisticsDBSeq ||
      indexDBs.get("indexDB").get.getLatestSequenceNumber > dBSeqNumbers.indexDBSeq ||
      indexDBs.get("indexMetaDB").get.getLatestSequenceNumber > dBSeqNumbers.indexMetaSeq ||
      relMetaDB.getLatestSequenceNumber > dBSeqNumbers.relMetaDBSeq ||
      relMapDBs.get("relationDB").get.getLatestSequenceNumber > dBSeqNumbers.relationDBSeq ||
      relMapDBs.get("inRelationDB").get.getLatestSequenceNumber > dBSeqNumbers.inRelationDBSeq ||
      relMapDBs.get("outRelationDB").get.getLatestSequenceNumber > dBSeqNumbers.outRelationDBSeq ||
      relMapDBs.get("relationTypeDB").get.getLatestSequenceNumber > dBSeqNumbers.relationTypeDBSeq ||
      nodeMetaDB.getLatestSequenceNumber > dBSeqNumbers.nodeMetaDBSeq ||
      nodeMapDBs.get("nodeDB").get.getLatestSequenceNumber > dBSeqNumbers.nodeDBSeq ||
      nodeMapDBs.get("nodeLabelDB").get.getLatestSequenceNumber > dBSeqNumbers.nodeLabelDBSeq)
      throw new Exception("The data is damaged, please clear the data and restart the service")

    statisticsDB.getLatestSequenceNumber < dBSeqNumbers.statisticsDBSeq ||
      indexDBs.get("indexDB").get.getLatestSequenceNumber < dBSeqNumbers.indexDBSeq ||
      indexDBs.get("indexMetaDB").get.getLatestSequenceNumber < dBSeqNumbers.indexMetaSeq ||
      relMetaDB.getLatestSequenceNumber < dBSeqNumbers.relMetaDBSeq ||
      relMapDBs.get("relationDB").get.getLatestSequenceNumber < dBSeqNumbers.relationDBSeq ||
      relMapDBs.get("inRelationDB").get.getLatestSequenceNumber < dBSeqNumbers.inRelationDBSeq ||
      relMapDBs.get("outRelationDB").get.getLatestSequenceNumber < dBSeqNumbers.outRelationDBSeq ||
      relMapDBs.get("relationTypeDB").get.getLatestSequenceNumber < dBSeqNumbers.relationTypeDBSeq ||
      nodeMetaDB.getLatestSequenceNumber < dBSeqNumbers.nodeMetaDBSeq ||
      nodeMapDBs.get("nodeDB").get.getLatestSequenceNumber < dBSeqNumbers.nodeDBSeq ||
      nodeMapDBs.get("nodeLabelDB").get.getLatestSequenceNumber < dBSeqNumbers.nodeLabelDBSeq
  }

  //leader
  def getDataFromDBs(embeddedDB:GraphFacade, dBSeqNumbers: DBSeqNumbers): Iterator[Map[String,Array[Byte]]] = {
    dBSeqNumbers.setCurrentSeqNum(embeddedDB)
    var maxLen: Long = 0L
    val mapRocksDBSeq = collection.mutable.Map[String,(RocksDBStorage, Long, Long)]()
    val mapRocskDBTXSeq = collection.mutable.Map[String,(RocksDBStorageTX, Long, Long)]()
    //    "nodeDB" -> nodeDB, "nodeLabelDB" -> nodeLabelDB
    //    Map("indexMetaDB"->indexMetaDB, "indexMetaDB"-> indexMetaDB)
    //    Map("relationDB" -> relationDB, "inRelationDB" -> inRelationDB, "outRelationDB" -> outRelationDB, "relationTypeDB" -> relationLabelDB)
    val nodeMapDBs = embeddedDB.nodeStoreAPI.getDBs()
    val nodeMetaDB = embeddedDB.nodeStoreAPI.getNodeMetaDB
    val relMapDBs = embeddedDB.relationshipStoreAPI.getDBs
    val relMetaDB = embeddedDB.relationshipStoreAPI.getMetaDB
    val indexDBs = embeddedDB.indexAPI.getDBS()
    val statisticsDB = embeddedDB.statisticsStoreAPI.db

    nodeMapDBs.foreach(p => mapRocskDBTXSeq.put(p._1, (p._2, p._2.getCurrentSeqNumber(),p._2.getLatestSequenceNumber)))
    relMapDBs.foreach(p => mapRocskDBTXSeq.put(p._1, (p._2, p._2.getCurrentSeqNumber(),p._2.getLatestSequenceNumber)))
    indexDBs.foreach(p => mapRocskDBTXSeq.put(p._1, (p._2, p._2.getCurrentSeqNumber(),p._2.getLatestSequenceNumber)))
    mapRocksDBSeq.put("nodeMetaDB", (nodeMetaDB, nodeMetaDB.getCurrentSeqNumber(),nodeMetaDB.getLatestSequenceNumber))
    mapRocksDBSeq.put("relMetaDB", (relMetaDB, relMetaDB.getCurrentSeqNumber(),relMetaDB.getLatestSequenceNumber))
    mapRocksDBSeq.put("statisticsDB", (statisticsDB, statisticsDB.getCurrentSeqNumber(),statisticsDB.getLatestSequenceNumber))

    mapRocksDBSeq.foreach(p => {if((p._2._3 - p._2._2) >= maxLen) maxLen = p._2._3 - p._2._2})
    mapRocskDBTXSeq.foreach(p => {if((p._2._3 - p._2._2) >= maxLen) maxLen = p._2._3 - p._2._2})

    val mapU: collection.mutable.Map[String, TransactionLogIterator] = mapRocksDBSeq.filter(p => (p._2._3 - p._2._2) >= 0)
      .map(p => (p._1,p._2._1.getWalIter()))
    val mapUTX: collection.mutable.Map[String,TransactionLogIterator] = mapRocskDBTXSeq.filter(p => (p._2._3 - p._2._2) >= 0)
      .map(p => (p._1,p._2._1.getWalIter()))

    var index = 0
    new Iterator[Map[String,Array[Byte]]] {

      override def hasNext: Boolean = index < (maxLen + 1)

      override def next(): Map[String,Array[Byte]] = {
        val m =  collection.mutable.Map[String,Array[Byte]]()
        mapU.foreach(p => {
          if(p._2.isValid){
            m.put(p._1, p._2.getBatch.writeBatch().data())

            p._2.next()
          }
        })
        mapUTX.foreach(p => {
          if(p._2.isValid){
            m.put(p._1, p._2.getBatch.writeBatch().data())

            p._2.next()
          }
        })
        index += 1
        m.toMap
      }
    }
  }

  //leader
  override def sentData(request: Raft.DataRequest, responseObserver: StreamObserver[Raft.DataResponse]): Unit = {
    val embeddedDB: GraphFacade = SystemFacade.getOrStartDBService("default").asInstanceOf[GraphFacade]
    //follower SeqNumbers
    val dBSeqNumbers = DBSeqNumbers(request.getNodeDBSeq, request.getNodeLabelDBSeq, request.getNodeMetaDBSeq, request.getRelationDBSeq,
      request.getInRelationDBSeq, request.getOutRelationDBSeq, request.getRelationTypeDBSeq,
      request.getRelMetaDBSeq, request.getIndexDBSeq, request.getIndexMetaSeq, request.getStatisticsDBSeq)

    val iter = getDataFromDBs(embeddedDB, dBSeqNumbers)
    while(iter.hasNext){
      val mapBytes: Map[String, Array[Byte]] = iter.next()
      val resp = Raft.DataResponse.newBuilder()
      mapBytes.foreach(kv => resp.putDBBytes(kv._1, ByteString.copyFrom(kv._2)))
      responseObserver.onNext(resp.build())
    }
    responseObserver.onCompleted()
  }
}