package org.grapheco.pandadb.facade
import org.grapheco.lynx.{LynxResult, runner}
import org.grapheco.lynx.runner.{NodeFilter, RelationshipFilter}
import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.structural.{LynxId, LynxNode, LynxNodeLabel, LynxPath, LynxPropertyKey, LynxRelationship, PathTriple}
import org.grapheco.pandadb.facade.Direction.Direction
import org.grapheco.pandadb.functions.{GraphBulkOperator, PandadbStatics}
import org.grapheco.pandadb.graph.{GraphModelImpl, LazyPandaRelationship, PandaNode}
import org.grapheco.pandadb.store.index.{IndexTransaction, PandaDBIndexManager}
import org.grapheco.pandadb.store.meta.StatisticsTransaction
import org.grapheco.pandadb.store.node.NodeStoreTransactionAPI
import org.grapheco.pandadb.store.relationship.RelationshipStoreTX
import org.grapheco.pandadb.store.transaction.TransactionState.{AWAITING_PREPARE, PREPARED, TransactionState}
import org.grapheco.pandadb.store.transaction.{InternalTransaction, TransactionState}
import org.grapheco.pandadb.util.Logging
import org.opencypher.v9_0.expressions.SemanticDirection

/**
 * @Author renhao
 * @Description:
 * @Data 2024/5/30 14:21
 * @Modified By:
 */
class PandaTransactionImpl(databaseName: String, nodeStoreTX: NodeStoreTransactionAPI, relationStoreTX: RelationshipStoreTX
                           , indexTX: IndexTransaction
                           , staticsStore: StatisticsTransaction) extends PandaTransaction with Logging {

  private val pandaDBIndexManager: PandaDBIndexManager = new PandaDBIndexManager(indexTX, nodeStoreTX)
  private val graphModel: GraphModelImpl = new GraphModelImpl(databaseName, nodeStoreTX, relationStoreTX, pandaDBIndexManager, staticsStore, ()=>{}) //TODO! share across queries
  private val transactions: List[InternalTransaction] = List(nodeStoreTX, relationStoreTX, indexTX, staticsStore)

  graphModel.registerAnnotatedClassWithTransaction(new GraphBulkOperator(this))
  graphModel.registerAnnotatedClassWithTransaction(new PandadbStatics(this))

  override def getState: TransactionState = {
    transactions.foreach(tx=>{
      if(tx.getState==AWAITING_PREPARE) {
        setState(TransactionState.AWAITING_COMMIT)
        return AWAITING_PREPARE
      }
    })
    PREPARED
  }

  override def commit(): Unit = {
    if(getState==AWAITING_PREPARE){
      logger.debug("A transaction is running and not ready to commit. If you want to force a commit, please execute setState (TransactionState. WAITING_CMMIT)")
    }else{
      transactions.foreach(_.commit())
    }
  }

  override def rollback(): Unit = {
    if(getState==AWAITING_PREPARE){
      logger.debug("A transaction is running and not ready to rollback.")
    }else{
      transactions.foreach(_.rollback())
    }
  }

  override def terminate(): Unit = transactions.foreach(_.close())

  override def close(): Unit = {
    if(getState==AWAITING_PREPARE){
      logger.debug("A transaction is running and not ready to close.")
    }else{
      transactions.foreach(_.close())
    }
  }

  override def executeQuery(cypher: String, param: Map[String, Any]): LynxResult = graphModel.cypher(cypher, param)

  override def schemaStatics(): Map[String, Map[String, Long]] = graphModel.schemaStatics()

  override def addNode(id: Option[Long], labels: Seq[String], nodeProps: Map[String, Any]): Long = graphModel.addNode(id, labels, nodeProps)

  override def addNodeByBatch(iter: Iterator[Map[String, Any]], labels: Seq[String]): Unit = graphModel.addNodeByBatch(iter, labels)

  def checkIndexStatus(nodeLabel:String, propKey: String): Boolean = graphModel.checkIndexStatus(nodeLabel, propKey)
  def generalRelByNodePropJoin(startNodeLabel: String, startNodeProp:String, endNodeLabel: String, endNodeProp: String, relType: String): Unit =
    graphModel.generalRelByNodePropJoin(startNodeLabel, startNodeProp, endNodeLabel, endNodeProp, relType)


  override def addRelationship(id: Option[Long], label: String, from: Long, to: Long, relProps: Map[String, Any]): Long =
    graphModel.addRelation(id, label, from, to, relProps)

  override def nodeAt(id: Long): Option[PandaNode] = graphModel.nodeAt(id)

  override def relationshipAt(id: Long): Option[LazyPandaRelationship] = graphModel.relationshipAt(id)

  override def allNodes(): Iterator[LynxNode] = graphModel.nodes()

  override def nodes(nodeFilter: NodeFilter): Iterator[LynxNode] = graphModel.nodes(nodeFilter)

  override def getNodeByLabel(label: String): Iterator[PandaNode] = graphModel.getNodeByLabel(label)

  override def allRelationships(): Iterator[PathTriple] = graphModel.relationships()

  override def relationships(relationshipFilter: RelationshipFilter): Iterator[PathTriple] =
    graphModel.relationships(relationshipFilter)

  override def paths(startNodeFilter: NodeFilter
                     , relationshipFilter: RelationshipFilter
                     , endNodeFilter: NodeFilter
                     , direction: Direction
                     , upperLimit: Int, lowerLimit: Int): Iterator[LynxPath] = {
    val semanticDirection = direction match {
      case Direction.BOTH => SemanticDirection.BOTH
      case Direction.INCOMING => SemanticDirection.INCOMING
      case Direction.OUTGOING => SemanticDirection.OUTGOING
    }
    graphModel.paths(startNodeFilter, relationshipFilter, endNodeFilter, semanticDirection, upperLimit, lowerLimit)
  }

  override def deleteNodesSafely(nodesIDs: Iterator[LynxId], forced: Boolean): Unit =
    graphModel.deleteNodesSafely(nodesIDs, forced)

  override def deleteRelations(ids: Iterator[LynxId]): Unit = graphModel.deleteRelations(ids)
  override def deleteRelationsByType(relType: String): Unit = graphModel.deleteRelationsByType(relType)

  override def setNodesProperties(nodeIds: Iterator[LynxId], data: Array[(String, LynxValue)], cleanExistProperties: Boolean): Iterator[Option[LynxNode]] =
    graphModel.setNodesProperties(nodeIds, data, cleanExistProperties)

  override def setNodesLabels(nodeIds: Iterator[LynxId], labels: Array[String]): Iterator[Option[LynxNode]] = graphModel.setNodesLabels(nodeIds, labels)

  override def setRelationshipsProperties(relationshipIds: Iterator[LynxId], data: Array[(String, LynxValue)], cleanExistProperties: Boolean): Iterator[Option[LynxRelationship]] =
    graphModel.setRelationshipsProperties(relationshipIds, data, cleanExistProperties)

  override def setRelationshipsType(relationshipIds: Iterator[LynxId], typeName: String): Iterator[Option[LynxRelationship]] =
    graphModel.setRelationshipsType(relationshipIds, typeName)

  override def removeNodesProperties(nodeIds: Iterator[LynxId], data: Array[String]): Iterator[Option[LynxNode]] =
    graphModel.removeNodesProperties(nodeIds, data)

  override def removeNodesLabels(nodeIds: Iterator[LynxId], labels: Array[String]): Iterator[Option[LynxNode]] =
    graphModel.removeNodesLabels(nodeIds, labels)

  override def removeRelationshipsProperties(relationshipIds: Iterator[LynxId], data: Array[String]): Iterator[Option[LynxRelationship]] =
    graphModel.removeRelationshipsProperties(relationshipIds, data)

  override def removeRelationshipsType(relationshipIds: Iterator[LynxId], typeName: String): Iterator[Option[LynxRelationship]] =
    graphModel.removeRelationshipType(relationshipIds, typeName)

  override def updateNode(lynxId: LynxId, labels: Seq[LynxNodeLabel], props: Map[LynxPropertyKey, LynxValue]): Option[LynxNode] =
    graphModel.write.updateNode(lynxId, labels, props)

  override def updateRelationShip(lynxId: LynxId, props: Map[LynxPropertyKey, LynxValue]): Option[LynxRelationship] =
    graphModel.write.updateRelationShip(lynxId, props)

  override def getAllLabelsInUse: Iterable[String] = {
    val schema = graphModel.schemaStatics
    schema.get("nodeMap").get.filter(kv=>kv._2>0).keys
  }

  override def getAllRelationshipTypesInUse: Iterable[String] = {
    val schema = graphModel.schemaStatics
    schema.get("relMap").get.filter(kv=>kv._2>0).keys
  }

  override def getAllLabels: Iterable[String] = {
    val schema = graphModel.schemaStatics
    schema.get("nodeMap").get.keys
  }

  override def getAllRelationTypes: Iterable[String] = {
    val schema = graphModel.schemaStatics
    schema.get("relMap").get.keys
  }

  override def getAllPropertyKeys: Iterable[String] = {
    val schema = graphModel.schemaStatics
    val nodePropMap = schema.get("nodePropMap").get.keys
    val relPropMap = schema.get("relPropMap").get.keys
    nodePropMap ++ relPropMap
  }

  override def getRelationshipsByNode(lynxNode: LynxNode, relationTypes: Seq[String], direction: Direction): Iterator[PathTriple] = {
    direction match {
      case Direction.OUTGOING  => graphModel.getRelationshipsByNode(lynxNode, relationTypes, SemanticDirection.OUTGOING)
      case Direction.INCOMING => graphModel.getRelationshipsByNode(lynxNode, relationTypes, SemanticDirection.INCOMING)
      case Direction.BOTH => graphModel.getRelationshipsByNode(lynxNode, relationTypes, SemanticDirection.BOTH)
    }
  }

  override def hasRelationship(lynxNode: LynxNode, relationTypes: Seq[String], direction: Direction): Boolean = {
    //TODO add key isExists Method in KV DB
    direction match {
      case Direction.OUTGOING  => graphModel.getRelationshipsByNode(lynxNode, relationTypes, SemanticDirection.OUTGOING).nonEmpty
      case Direction.INCOMING => graphModel.getRelationshipsByNode(lynxNode, relationTypes, SemanticDirection.INCOMING).nonEmpty
      case Direction.BOTH => graphModel.getRelationshipsByNode(lynxNode, relationTypes, SemanticDirection.BOTH).nonEmpty
    }
  }
}
