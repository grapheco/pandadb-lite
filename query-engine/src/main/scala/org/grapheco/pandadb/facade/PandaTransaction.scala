package org.grapheco.pandadb.facade

import org.grapheco.lynx.LynxResult
import org.grapheco.lynx.runner.{NodeFilter, RelationshipFilter}
import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.structural.{LynxId, LynxNode, LynxNodeLabel, LynxPath, LynxPropertyKey, LynxRelationship, PathTriple}
import org.grapheco.pandadb.facade.Direction.Direction
import org.grapheco.pandadb.graph.{LazyPandaRelationship, PandaNode}
import org.grapheco.pandadb.store.transaction.TransactionState.{PREPARED, STARTED, TransactionState}

import javax.management.relation.RelationType

/**
 * @Author renhao
 * @Description:
 * @Data 2024/5/30 11:11
 * @Modified By:
 */
abstract class PandaTransaction {

  private var state: TransactionState = PREPARED

  def getState: TransactionState = state
  def setState(newState: TransactionState): Unit = state=newState
  def commit(): Unit
  def rollback(): Unit
  def terminate(): Unit
  def close(): Unit

  def executeQuery(query: String, param: Map[String, Any] = Map.empty[String, Any]): LynxResult

  def getAllLabelsInUse: Iterable[String]
  def getAllRelationshipTypesInUse: Iterable[String]
  def getAllLabels: Iterable[String]
  def getAllRelationTypes: Iterable[String]
  def getAllPropertyKeys: Iterable[String]

  def schemaStatics(): Map[String, Map[String, Long]]
  def checkIndexStatus(nodeLabel:String, propKey: String): Boolean
  def generalRelByNodePropJoin(startNodeLabel: String, startNodeProp:String, endNodeLabel: String, endNodeProp: String, relType: String): Unit

  def addNode(id: Option[Long], labels: Seq[String], nodeProps: Map[String, Any]): Long
  def addNodeByBatch(iter: Iterator[Map[String, Any]], labels: Seq[String]): Unit
  def addRelationship(id: Option[Long], label: String, from: Long, to: Long, relProps: Map[String, Any]): Long

  def nodeAt(id: Long): Option[LynxNode]
  def relationshipAt(id: Long): Option[LazyPandaRelationship]

  def allNodes(): Iterator[LynxNode]
  def nodes(nodeFilter: NodeFilter): Iterator[LynxNode]
  def getNodeByLabel(label: String): Iterator[PandaNode]

  def allRelationships(): Iterator[PathTriple]
  def relationships(relationshipFilter: RelationshipFilter): Iterator[PathTriple]

  def paths(startNodeFilter: NodeFilter,
            relationshipFilter: RelationshipFilter,
            endNodeFilter: NodeFilter,
            direction: Direction,
            upperLimit: Int,
            lowerLimit: Int): Iterator[LynxPath]

  def getRelationshipsByNode(lynxNode: LynxNode, relationTypes: Seq[String]=Seq.empty, direction: Direction = Direction.OUTGOING ): Iterator[PathTriple]
  def hasRelationship(lynxNode: LynxNode, relationTypes: Seq[String], direction: Direction = Direction.OUTGOING): Boolean

  def deleteNodesSafely(nodesIDs: Iterator[LynxId], forced: Boolean)
  def deleteRelations(ids: Iterator[LynxId]): Unit
  def deleteRelationsByType(relType: String): Unit
  def setNodesProperties(nodeIds: Iterator[LynxId], data: Array[(String, LynxValue)], cleanExistProperties: Boolean): Iterator[Option[LynxNode]]
  def setNodesLabels(nodeIds: Iterator[LynxId], labels: Array[String]): Iterator[Option[LynxNode]]
  def setRelationshipsProperties(relationshipIds: Iterator[LynxId], data: Array[(String, LynxValue)], cleanExistProperties: Boolean): Iterator[Option[LynxRelationship]]
  def setRelationshipsType(relationshipIds: Iterator[LynxId], typeName: String): Iterator[Option[LynxRelationship]]
  def removeNodesProperties(nodeIds: Iterator[LynxId], data: Array[String]): Iterator[Option[LynxNode]]
  def removeNodesLabels(nodeIds: Iterator[LynxId], labels: Array[String]): Iterator[Option[LynxNode]]
  def removeRelationshipsProperties(relationshipIds: Iterator[LynxId], data: Array[String]): Iterator[Option[LynxRelationship]]
  def removeRelationshipsType(relationshipIds: Iterator[LynxId], typeName: String): Iterator[Option[LynxRelationship]]
  def updateNode(lynxId: LynxId, labels: Seq[LynxNodeLabel], props: Map[LynxPropertyKey, LynxValue]): Option[LynxNode]
  def updateRelationShip(lynxId: LynxId, props: Map[LynxPropertyKey, LynxValue]): Option[LynxRelationship]

}

object Direction extends Enumeration {
  type Direction = Value
  val OUTGOING, INCOMING, BOTH = Value
}


