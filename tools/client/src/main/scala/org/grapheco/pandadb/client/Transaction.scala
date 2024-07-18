package org.grapheco.pandadb.client

import com.google.protobuf.ByteString
import io.grpc.netty.shaded.io.netty.buffer.ByteBuf
import org.grapheco.lynx.{LynxRecord, LynxResult}
import org.grapheco.lynx.lynxrpc.{LynxByteBufFactory, LynxValueDeserializer, LynxValueSerializer}
import org.grapheco.lynx.runner.{NodeFilter, RelationshipFilter}
import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.composite.LynxMap
import org.grapheco.lynx.types.structural.{LynxId, LynxNode, LynxNodeLabel, LynxPath, LynxPropertyKey, LynxRelationship, PathTriple}
import org.grapheco.lynx.util.FormatUtils
import org.grapheco.pandadb.facade.Direction.Direction
import org.grapheco.pandadb.facade.PandaTransaction
import org.grapheco.pandadb.graph.LazyPandaRelationship
import org.grapheco.pandadb.network.{PandaQueryServiceGrpc, Query}

import scala.collection.JavaConverters.asScalaIteratorConverter

/**
 * @Author renhao
 * @Description:
 * @Data 2024/7/8 16:36
 * @Modified By:
 */
class Transaction (txId: String, blockingStub: PandaQueryServiceGrpc.PandaQueryServiceBlockingStub) extends PandaTransaction {

  private val requestBuilder = Query.TransactionId.newBuilder()
  requestBuilder.setTxId(txId)
  private val request:Query.TransactionId = requestBuilder.build()
  override def commit(): Unit = blockingStub.commit(request)

  override def rollback(): Unit = blockingStub.rollback(request)

  override def terminate(): Unit = ???

  override def close(): Unit = blockingStub.close(request)

  override def executeQuery(query: String, params: Map[String, Any]): LynxResult = {
    val queryRequestBuilder = Query.QueryRequestWithId.newBuilder()
    queryRequestBuilder.setStatement(query)
    queryRequestBuilder.setTxId(txId)
    val lynxSerializer: LynxValueSerializer = new LynxValueSerializer
    params.foreach(param => queryRequestBuilder.putParameters(param._1, ByteString.copyFrom(lynxSerializer.encodeAny(param._2))))
    val request: Query.QueryRequestWithId = queryRequestBuilder.build()
    val response: Iterator[Query.QueryResponse] = blockingStub.queryWithTransactionId(request).asScala
    ClientUtils.deQueryResponse(response)
  }

  override def getAllLabelsInUse: Iterable[String] = ???

  override def getAllRelationshipTypesInUse: Iterable[String] = ???

  override def getAllLabels: Iterable[String] = ???

  override def getAllRelationTypes: Iterable[String] = ???

  override def getAllPropertyKeys: Iterable[String] = ???

  override def addNode(id: Option[Long], labels: Seq[String], nodeProps: Map[String, Any]): Long = ???

  override def addRelationship(id: Option[Long], label: String, from: Long, to: Long, relProps: Map[String, Any]): Long = ???

  override def nodeAt(id: Long): Option[LynxNode] = ???

  override def relationshipAt(id: Long): Option[LazyPandaRelationship] = ???

  override def allNodes(): Iterator[LynxNode] = ???

  override def nodes(nodeFilter: NodeFilter): Iterator[LynxNode] = ???

  override def allRelationships(): Iterator[PathTriple] = ???

  override def relationships(relationshipFilter: RelationshipFilter): Iterator[PathTriple] = ???

  override def paths(startNodeFilter: NodeFilter, relationshipFilter: RelationshipFilter, endNodeFilter: NodeFilter, direction: Direction, upperLimit: Int, lowerLimit: Int): Iterator[LynxPath] = ???

  override def getRelationshipsByNode(lynxNode: LynxNode, relationTypes: Seq[String], direction: Direction): Iterator[PathTriple] = ???

  override def hasRelationship(lynxNode: LynxNode, relationTypes: Seq[String], direction: Direction): Boolean = ???

  override def deleteNodesSafely(nodesIDs: Iterator[LynxId], forced: Boolean): Unit = ???

  override def deleteRelations(ids: Iterator[LynxId]): Unit = ???

  override def setNodesProperties(nodeIds: Iterator[LynxId], data: Array[(String, LynxValue)], cleanExistProperties: Boolean): Iterator[Option[LynxNode]] = ???

  override def setNodesLabels(nodeIds: Iterator[LynxId], labels: Array[String]): Iterator[Option[LynxNode]] = ???

  override def setRelationshipsProperties(relationshipIds: Iterator[LynxId], data: Array[(String, LynxValue)], cleanExistProperties: Boolean): Iterator[Option[LynxRelationship]] = ???

  override def setRelationshipsType(relationshipIds: Iterator[LynxId], typeName: String): Iterator[Option[LynxRelationship]] = ???

  override def removeNodesProperties(nodeIds: Iterator[LynxId], data: Array[String]): Iterator[Option[LynxNode]] = ???

  override def removeNodesLabels(nodeIds: Iterator[LynxId], labels: Array[String]): Iterator[Option[LynxNode]] = ???

  override def removeRelationshipsProperties(relationshipIds: Iterator[LynxId], data: Array[String]): Iterator[Option[LynxRelationship]] = ???

  override def removeRelationshipsType(relationshipIds: Iterator[LynxId], typeName: String): Iterator[Option[LynxRelationship]] = ???

  override def updateNode(lynxId: LynxId, labels: Seq[LynxNodeLabel], props: Map[LynxPropertyKey, LynxValue]): Option[LynxNode] = ???

  override def updateRelationShip(lynxId: _root_.org.grapheco.lynx.types.structural.LynxId, props: _root_.scala.collection.immutable.Map[_root_.org.grapheco.lynx.types.structural.LynxPropertyKey, _root_.org.grapheco.lynx.types.LynxValue]): _root_.scala.Option[_root_.org.grapheco.lynx.types.structural.LynxRelationship] = ???

}

