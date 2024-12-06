package org.grapheco.pandadb.raft

import com.google.protobuf.ByteString
import io.grpc.Deadline
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.facade.{GraphFacade, SystemFacade}
import org.grapheco.pandadb.network.{PandaRaftServiceGrpc, Raft}
import org.grapheco.pandadb.network.Raft.{DataRequest, HeartRequest}
import org.grapheco.pandadb.serializer.NodeSerializer
import org.grapheco.pandadb.store.storage.{RocksDBStorage, RocksDBStorageFactory, RocksDBStorageTX}
import org.grapheco.pandadb.test.TestUtils
import org.grapheco.pandadb.util.Logging
import org.rocksdb.{WriteBatch, WriteOptions}

import java.util.concurrent.TimeUnit

class RaftClient(val host: String, port: Int) extends Logging{
  private val channel = NettyChannelBuilder.forAddress(host, port)
    .maxInboundMessageSize(1024*1024*1024)
    .usePlaintext().build();
  private val blockingStub: PandaRaftServiceGrpc.PandaRaftServiceBlockingStub = PandaRaftServiceGrpc.newBlockingStub(channel)

  //leader follower
  def requestVote(term: Int, candidateId: String): Int = {
    val voteRequestBuilder = Raft.VoteRequest.newBuilder()
    voteRequestBuilder.setTerm(term)
    voteRequestBuilder.setCandidateId(candidateId)
    val request = voteRequestBuilder.build()
    try{
      val response: Raft.VoteResponse = blockingStub.withDeadline(Deadline.after(2, TimeUnit.SECONDS)).requestVote(request)
      response.getBoolean
    }catch {
      case e: Exception =>
        logger.warn(e.getMessage)
        1
    }
  }
  // leader
  def sentHeart(raftNode: RaftNode): Unit = {
    val request = HeartRequest.newBuilder()
    request.setCandidateId(raftNode.id)

    val embeddedDB = SystemFacade.getOrStartDBService("default").asInstanceOf[GraphFacade]
    val nodeMapDBs = embeddedDB.nodeStoreAPI.getDBs()
    request.setNodeDBSeq(nodeMapDBs.get("nodeDB").get.getLatestSequenceNumber)
    request.setNodeLabelDBSeq(nodeMapDBs.get("nodeLabelDB").get.getLatestSequenceNumber)
    request.setNodeMetaDbSeq(embeddedDB.nodeStoreAPI.getNodeMetaDB.getLatestSequenceNumber)

    val relMapDBs = embeddedDB.relationshipStoreAPI.getDBs
    request.setRelationDBSeq(relMapDBs.get("relationDB").get.getLatestSequenceNumber)
    request.setInRelationDBSeq(relMapDBs.get("inRelationDB").get.getLatestSequenceNumber)
    request.setOutRelationDBSeq(relMapDBs.get("outRelationDB").get.getLatestSequenceNumber)
    request.setRelationTypeDBSeq(relMapDBs.get("relationTypeDB").get.getLatestSequenceNumber)
    request.setRelMetaDBSeq(embeddedDB.relationshipStoreAPI.getMetaDB.getLatestSequenceNumber)

    val indexMapDBs = embeddedDB.indexAPI.getDBS()
    request.setIndexDBSeq(indexMapDBs.get("indexDB").get.getLatestSequenceNumber)
    request.setIndexMetaSeq(indexMapDBs.get("indexMetaDB").get.getLatestSequenceNumber)

    request.setStatisticsDBSeq(embeddedDB.statisticsStoreAPI.db.getLatestSequenceNumber)

    blockingStub.withDeadline(Deadline.after(600, TimeUnit.MILLISECONDS)).getHeart(request.build())
  }
  //follower
  def updateData(): Unit = {
    val request = DataRequest.newBuilder()

    val embeddedDB = SystemFacade.getOrStartDBService("default").asInstanceOf[GraphFacade]
    val nodeMapDBs = embeddedDB.nodeStoreAPI.getDBs()
    request.setNodeDBSeq(nodeMapDBs.get("nodeDB").get.getLatestSequenceNumber)
    request.setNodeLabelDBSeq(nodeMapDBs.get("nodeLabelDB").get.getLatestSequenceNumber)
    request.setNodeMetaDBSeq(embeddedDB.nodeStoreAPI.getNodeMetaDB.getLatestSequenceNumber)

    val relMapDBs = embeddedDB.relationshipStoreAPI.getDBs
    request.setRelationDBSeq(relMapDBs.get("relationDB").get.getLatestSequenceNumber)
    request.setInRelationDBSeq(relMapDBs.get("inRelationDB").get.getLatestSequenceNumber)
    request.setOutRelationDBSeq(relMapDBs.get("outRelationDB").get.getLatestSequenceNumber)
    request.setRelationTypeDBSeq(relMapDBs.get("relationTypeDB").get.getLatestSequenceNumber)
    request.setRelMetaDBSeq(embeddedDB.relationshipStoreAPI.getMetaDB.getLatestSequenceNumber)

    val indexMapDBs = embeddedDB.indexAPI.getDBS()
    request.setIndexDBSeq(indexMapDBs.get("indexDB").get.getLatestSequenceNumber)
    request.setIndexMetaSeq(indexMapDBs.get("indexMetaDB").get.getLatestSequenceNumber)

    request.setStatisticsDBSeq(embeddedDB.statisticsStoreAPI.db.getLatestSequenceNumber)

    val response = blockingStub.sentData(request.build())
    val writeOptions = new WriteOptions()
    while (response.hasNext){
      //  indexDB indexMetaDB nodeDB nodeLabelDB relationDB inRelationDB outRelationDB
      //  relationTypeDB nodeMetaDB relMetaDB statisticsDB
      val m = response.next().getDBBytesMap

      val nodeMetadata: Array[Byte] = m.getOrDefault("nodeMetaDB", ByteString.EMPTY).toByteArray
      val relMetaData: Array[Byte] = m.getOrDefault("relMetaDB", ByteString.EMPTY).toByteArray
      writeDataToDB(embeddedDB.nodeStoreAPI.getNodeMetaDB, nodeMetadata, writeOptions)
      writeDataToDB(embeddedDB.relationshipStoreAPI.getMetaDB, relMetaData, writeOptions)
      embeddedDB.nodeStoreAPI.nodeLabelNameStore.loadAll()
      embeddedDB.nodeStoreAPI.propertyNameStore.loadAll()
      embeddedDB.relationshipStoreAPI.relationshipTypeNameStore.loadAll()
      embeddedDB.relationshipStoreAPI.propertyNameStore.loadAll()

      embeddedDB.nodeStoreAPI.nodeLabelNameStore.mapInt2String.keys
        .map(NodeSerializer.encodeShardKeyByLabel(_))
        .foreach(key => {
          nodeMapDBs.get("nodeDB").get.getCFHandler(key)
        })
      embeddedDB.relationshipStoreAPI.relationshipTypeNameStore.mapInt2String.keys
        .map(NodeSerializer.encodeShardKeyByLabel(_))
        .foreach(key => {
          relMapDBs.get("relationDB").get.getCFHandler(key)
          relMapDBs.get("inRelationDB").get.getCFHandler(key)
          relMapDBs.get("outRelationDB").get.getCFHandler(key)
        })

      val indexDBData: Array[Byte]= m.getOrDefault("indexDB", ByteString.EMPTY).toByteArray
      val indexMetaDBData: Array[Byte] = m.getOrDefault("indexMetaDB", ByteString.EMPTY).toByteArray
      writeDataToTXDB(indexMapDBs.get("indexDB").get, indexDBData, writeOptions)
      writeDataToTXDB(indexMapDBs.get("indexMetaDB").get, indexMetaDBData, writeOptions)

      val nodeDBData: Array[Byte] = m.getOrDefault("nodeDB", ByteString.EMPTY).toByteArray
      val nodeLabelData: Array[Byte] = m.getOrDefault("nodeLabelDB", ByteString.EMPTY).toByteArray
      writeDataToTXDB(nodeMapDBs.get("nodeDB").get, nodeDBData, writeOptions)
      writeDataToTXDB(nodeMapDBs.get("nodeLabelDB").get, nodeLabelData, writeOptions)

      val relationDBData: Array[Byte] = m.getOrDefault("relationDB", ByteString.EMPTY).toByteArray
      val inRelationDBData: Array[Byte] = m.getOrDefault("inRelationDB", ByteString.EMPTY).toByteArray
      val outRelationDBData: Array[Byte] = m.getOrDefault("outRelationDB", ByteString.EMPTY).toByteArray
      val relationDBTypeData: Array[Byte] = m.getOrDefault("relationTypeDB", ByteString.EMPTY).toByteArray

      writeDataToTXDB(relMapDBs.get("relationDB").get, relationDBData, writeOptions)
      writeDataToTXDB(relMapDBs.get("inRelationDB").get, inRelationDBData, writeOptions)
      writeDataToTXDB(relMapDBs.get("outRelationDB").get, outRelationDBData, writeOptions)
      writeDataToTXDB(relMapDBs.get("relationTypeDB").get, relationDBTypeData, writeOptions)

      val statisticData: Array[Byte] = m.getOrDefault("statisticsDB", ByteString.EMPTY).toByteArray
      writeDataToDB(embeddedDB.statisticsStoreAPI.db, statisticData, writeOptions)
      embeddedDB.statisticsStoreAPI.init()
    }
    writeOptions.close()
  }

  private def writeDataToDB(rocksDBStorage: RocksDBStorage, data: Array[Byte], writeOptions: WriteOptions): Unit = {
    if(data.nonEmpty){
      val batch = new WriteBatch(data)
      rocksDBStorage.write(writeOptions, batch)
      batch.close()
    }
  }

  private def writeDataToTXDB(rocksDBStorage: RocksDBStorageTX, data: Array[Byte], writeOptions: WriteOptions): Unit = {
    //TODO Remove transaction
    if(data.nonEmpty){
      val path = PandaInstanceContext.getDataPath
      TestUtils.checkAndDeleteFile(s"$path/temp")
      val tempDB = RocksDBStorageFactory.getDB(s"$path/temp")

      val embeddedDB = SystemFacade.getOrStartDBService("default").asInstanceOf[GraphFacade]
      embeddedDB.nodeStoreAPI.nodeLabelNameStore.mapInt2String.keys
        .map(NodeSerializer.encodeShardKeyByLabel(_))
        .foreach(key => {
          tempDB.getCFHandler(key)
        })
      embeddedDB.relationshipStoreAPI.relationshipTypeNameStore.mapInt2String.keys
        .map(NodeSerializer.encodeShardKeyByLabel(_))
        .foreach(key => {
          tempDB.getCFHandler(key)
        })

      val batch = new WriteBatch(data)
      tempDB.write(writeOptions, batch)
      val tx = rocksDBStorage.beginTransaction()

      (tempDB.getShards() ++ Array(null)).foreach(shardKey => {
        val iter = tempDB.newIterator(shardKey)
        iter.seekToFirst()
        val writeBatch = new WriteBatch()
        while (iter.isValid){
          writeBatch.put(rocksDBStorage.getCFHandler(shardKey), iter.key(), iter.value())
          iter.next()
        }

        tx.write(writeBatch)
        iter.close()
        writeBatch.close()
      })
      tx.commit()
      tx.close()
      batch.close()
      tempDB.close()
    }
  }

  def close(): Unit = {
    channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
  }
}
