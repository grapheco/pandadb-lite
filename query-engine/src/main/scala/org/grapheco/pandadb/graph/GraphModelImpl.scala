package org.grapheco.pandadb.graph

import org.grapheco.lynx.LynxResult
import org.grapheco.lynx.physical._
import org.grapheco.lynx.runner.{CypherRunner, GraphModel, Index, NodeFilter, RelationshipFilter, Statistics, WriteTask}
import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.structural._
import org.grapheco.pandadb.exception.{RelationshipNotFoundException, UnsupportedSyntaxException}
import org.grapheco.pandadb.functions.{FullTextIndexFunctions, PandadbStatics}
import org.grapheco.pandadb.serializer.BaseSerializer
import org.grapheco.pandadb.serializer.SerializerExtendedDataType.getFunctionsClass
import org.grapheco.pandadb.store.index.PandaDBIndexManager
import org.grapheco.pandadb.store.meta.StatisticsTransaction
import org.grapheco.pandadb.store.meta.TypeManager.{PropertyId, TypeId}
import org.grapheco.pandadb.store.node._
import org.grapheco.pandadb.store.relationship._
import org.grapheco.pandadb.util.{Logging, ParallelCollection}
import org.opencypher.v9_0.expressions.SemanticDirection
import org.opencypher.v9_0.expressions.SemanticDirection.{BOTH, INCOMING, OUTGOING}

import scala.collection.parallel._
import scala.collection.concurrent.TrieMap
import scala.collection.mutable.{ArrayBuffer, ListBuffer}

/**
 * @ClassName PandaTransactionImpl
 * @Description Needs further impl.
 * @Author huchuan
 * @Date 2022/3/24
 * @Version 0.1
 */
class GraphModelImpl(val databaseName: String, val nodeStore: NodeStoreSPI,
                     val relationStore: RelationStoreSPI,
                     val pandaDBindexManager: PandaDBIndexManager,
                     val statisticsStore: StatisticsTransaction,
                     onClose: => Unit
                 ) extends Logging with GraphModel{

  override val indexManager = pandaDBindexManager

  private val runner: CypherRunner = new CypherRunner(this)

  private def nodeLabelNameToId(name: String): Option[Int] = {
    val nodeLabelId: Option[Int] = nodeStore.getLabelId(name)
    nodeLabelId match {
      case Some(labelId) => Some(labelId)
      case None => {
        nodeStore.addLabel(name)
        nodeStore.getLabelId(name)
      }
    }
  }

  private def nodePropNameToId(name: String): Option[Int] = {
    val propId = nodeStore.getPropertyKeyId(name)
    propId match {
      case Some(propertyId) => Some(propertyId)
      case None => {
        nodeStore.addPropertyKey(name)
        nodeStore.getPropertyKeyId(name)
      }
    }
  }

  private def relTypeNameToId(name: String): Option[Int] = {
    val relTypeId = relationStore.getRelationTypeId(name)
    relTypeId match {
      case Some(typeId) => Some(typeId)
      case None => {
        relationStore.addRelationType(name)
        relationStore.getRelationTypeId(name)
      }
    }

  }

  private def relPropNameToId(name: String): Option[Int] = {
    val propId = relationStore.getPropertyKeyId(name)
    propId match {
      case Some(propertyKeyId) => Some(propertyKeyId)
      case None => {
        relationStore.addPropertyKey(name)
        relationStore.getPropertyKeyId(name)
      }
    }
  }

  private def mapLynxNodeLabel(id: Int): LynxNodeLabel =
    nodeStore.getLabelName(id).map(LynxNodeLabel).getOrElse(LynxNodeLabel("unknown"))

  private def mapLynxRelationshipType(id: Int): LynxRelationshipType =
    relationStore.getRelationTypeName(id).map(LynxRelationshipType).getOrElse(LynxRelationshipType("unknown"))

  private def mapLynxPropKeyOfNodes(id: Int): LynxPropertyKey =
    nodeStore.getPropertyKeyName(id).map(LynxPropertyKey).getOrElse(LynxPropertyKey("unknown"))

  private def mapLynxPropKeyOfRelationships(id: Int): LynxPropertyKey =
    relationStore.getPropertyKeyName(id).map(LynxPropertyKey).getOrElse(LynxPropertyKey("unknown"))

  def addNode(id: Option[Long], labels: Seq[String], nodeProps: Map[String, Any]): Long = {
    val nodeId = id.getOrElse(nodeStore.newNodeId())
    val labelIds = labels.map(nodeStore.addLabel).toArray
    val props = nodeProps.map(v => (nodeStore.addPropertyKey(v._1), v._2))
    val node = StoredNodeWithProperty.asStoredNode(nodeId, labelIds, props)
    nodeStore.addNode(node)
    val propsBytes = node.props
    indexManager.getIndexHandlerOfLabels(labels).foreach{indexHandler => {
      val propId = indexHandler.getPropId
      if(propsBytes.keys.toSet.contains(propId)){
        indexHandler.indexNode((propsBytes.get(propId).get,propId), true) //todo move to indexmanager
        logger.debug(s"indexHandler $indexHandler, node $node")
      }
    }}
    //TODO nodeStore and indices would become inconsistency with each other if this statement aborted due to exceptions or machine failure,
    statisticsStore.updateTask.increaseNodeCount(1)
    labelIds.foreach(statisticsStore.updateTask.increaseNodeLabelCount(_, 1))
    nodeId
  }

  def addNodeByBatch(iter: Iterator[Map[String, Any]], labels: Seq[String]): Unit = {
    val count = nodeStore.addNodeByBatch(iter, labels)
    statisticsStore.updateTask.increaseNodeCount(count)
    labels.foreach(label => statisticsStore.updateTask.increaseNodeLabelCount(nodeLabelNameToId(label).get, count))
  }

  def generalRelByNodePropJoin(startNodeLabel: String, startNodeProp:String, endNodeLabel: String, endNodeProp: String, relType: String): Unit = {
    val startLabelId = nodeLabelNameToId(startNodeLabel).getOrElse(throw new Exception(s"There are no $startNodeLabel"))
    val startPropId = nodePropNameToId(startNodeProp).getOrElse(throw new Exception(s"There are no $startNodeProp"))

    indexManager.createIndexN(Index(LynxNodeLabel(endNodeLabel), Set(LynxPropertyKey(endNodeProp)) ))

    val endIndexHandler = indexManager.findIndexHandler(Seq(LynxNodeLabel(endNodeLabel)), collection.immutable.Set(LynxPropertyKey(endNodeProp)), true)
    if(endIndexHandler.isEmpty) throw new Exception(s"$endNodeLabel-$endNodeProp index Not Available please run create index on:$endNodeLabel($endNodeProp)")
    val indexHandler = endIndexHandler.get._1
    val iter = nodeStore.getPropsByLabel(startLabelId, startPropId)
    val result = iter.map(node => {
      val startId = node._2
      val endNodeIds: Seq[Long] = indexHandler.search(Map(endNodeProp -> BaseSerializer.decodeAny(node._1))).toSeq
//      endNodeIds.map(endNodeId => StoredRelationship.createStoredRelationship(relationStore.newRelationId(), startId, endNodeId, typeId, Map.empty))
      endNodeIds.map(endNodeId => (relationStore.newRelationId(), relType, NodeId(startId), NodeId(endNodeId), Map[String, Any]()))
    }).flatMap(x=>x)

    val listBuffer = new ListBuffer[(Long, String, NodeId, NodeId, Map[String, Any])]()
    while (result.hasNext){
      listBuffer.append(result.next())
      if(listBuffer.length == 800){
        addRelationBatch(listBuffer)
        listBuffer.clear()
      }
    }
    addRelationBatch(listBuffer)
  }

  def checkIndexStatus(nodeLabel:String, propKey: String): Boolean =
    indexManager.findIndexHandler(Seq(LynxNodeLabel(nodeLabel)), collection.immutable.Set(LynxPropertyKey(propKey)), true).nonEmpty

  def addRelationBatch(rels: Seq[(Long, String, NodeId, NodeId, Map[String, Any])]): Unit = {
    val seqs = rels.map(rel => {
      val typeId = relationStore.addRelationType(rel._2)
      statisticsStore.updateTask.increaseRelationCount(1)
      statisticsStore.updateTask.increaseRelationTypeCount(typeId, 1)
//      createStoredRelationship(id: Long, from: Long, to: Long, typeId: Int, props: Map[Int, Any])
      StoredRelationship.createStoredRelationship(rel._1, rel._3.value, rel._4.value,typeId
        , rel._5.map(kv => (relationStore.addPropertyKey(kv._1), kv._2)))
    })
    relationStore.addRelation(seqs)
  }

  def addRelation(id: Option[Long], label: String, from: Long, to: Long, relProps: Map[String, Any]): Long = {
    val rid = id.getOrElse(relationStore.newRelationId())
    val labelId = relationStore.addRelationType(label)
    val props = relProps.map(v => (relationStore.addPropertyKey(v._1), v._2))
    val rel = StoredRelationship.createStoredRelationship(rid, from, to, labelId, props)
    relationStore.addRelation(rel)
    statisticsStore.updateTask.increaseRelationCount(1)
    statisticsStore.updateTask.increaseRelationTypeCount(labelId, 1)
    rid
  }

  protected def mapNode(node: StoredNode): PandaNode = {
    PandaNode(node.id,
      node.labelIds.map(mapLynxNodeLabel).toSeq,
      node.properties.toSeq.map { case (keyId, value) => (mapLynxPropKeyOfNodes(keyId).value, LynxValue(value))})
  }

  protected def mapNode(nodeId: Long): LazyPandaNode = {
    LazyPandaNode(nodeId, nodeStore)
  }

  protected def mapRelation(rel: StoredRelationship): LazyPandaRelationship = {
    LazyPandaRelationship(rel.id,
      rel.from, rel.to,
      relationStore.getRelationTypeName(rel.typeId).map(LynxRelationshipType),
      relationStore)
  }

  def nodeAt(id: Long): Option[PandaNode] = nodeStore.getNodeById(id).map(mapNode)

  def nodeAt(lynxId: LynxId): Option[PandaNode] = nodeAt(lynxId.toLynxInteger.value)

  def relationshipAt(id: Long): Option[LazyPandaRelationship] = relationStore.getRelationById(id).map(mapRelation)

  def relationshipAt(lynxId: LynxId): Option[LazyPandaRelationship] = relationshipAt(lynxId.toLynxInteger.value)

  implicit def lynxId2NodeId(lynxId: LynxId): LynxNodeId = LynxNodeId(lynxId.value.asInstanceOf[Long])

  implicit def lynxId2RelationshipId(lynxId: LynxId): LynxRelationshipId = LynxRelationshipId(lynxId.value.asInstanceOf[Long])

  /**
   * An WriteTask object needs to be returned.
   * There is no default implementation, you must override it.
   *
   * @return The WriteTask object
   */
  override def write: WriteTask = this._writeTask

  /**
   * All nodes.
   *
   * @return An Iterator of all nodes.
   */
  override def nodes(): Iterator[LynxNode] = nodeStore.allNodes().map(mapNode)

  def getNodeByLabel(label: String): Iterator[PandaNode] = nodeStore.getNodesByLabel(nodeLabelNameToId(label).get).map(mapNode(_))

  /*
    * Filter the nodes.
    * Returns: An iterator of filtered nodes.
    * */
  override def nodes(nodeFilter: NodeFilter): Iterator[LynxNode] = {
    val nodeId: Option[Long] = nodeFilter.properties.get(getIdPropKey).map(_.value.asInstanceOf[Long])
    if( nodeId.nonEmpty ) return nodeAt(NodeId(nodeId.get)).iterator.filter(nodeFilter.matches(_, getIdPropKey))
    val labels = nodeFilter.labels
    val properties = nodeFilter.properties.keys.toSet
    val indexHandlerOption = indexManager.findIndexHandler(labels, properties, true)
    logger.debug(s"try to filter nodes using NodeFilter $nodeFilter and IndexHandler $indexHandlerOption")
    if (indexHandlerOption.nonEmpty){
      val (indexHandler, indexedLabel, indexedPros) = indexHandlerOption.get
      val (indexedKVs, remainKVs) = nodeFilter.properties.partition(pair => indexedPros.contains(pair._1))
      val newNodeFilter = NodeFilter(nodeFilter.labels.filter(_ != indexedLabel), remainKVs, nodeFilter.propOps)
      logger.debug(s"filtering nodes using IndexHandler $indexHandler and NodeFilter $newNodeFilter")
      val iter = indexHandler.search(indexedKVs.map {kv =>
        nodeStore.getPropertyKeyId(kv._1.value).get.toString -> kv._2.value
      }).map(nodeId => mapNode(nodeId))
      if (newNodeFilter.labels.isEmpty && remainKVs.isEmpty) iter
      else iter.filter(newNodeFilter.matches(_))
    }else if(labels.length>0){
      labels.map(label=>nodeStore.getNodesByLabel(nodeLabelNameToId(label.value).get))
        .iterator.flatten.map(n=>mapNode(n))
        .filter(nodeFilter.matches(_))
    }else{
      nodes().filter(nodeFilter.matches(_))
    }
  }

  override def relationships(relationshipFilter: RelationshipFilter): Iterator[PathTriple] = {
    relationships().filter(f => relationshipFilter.matches(f.storedRelation))
  }

  def getOutRelationships(keys: (Long,Int)*): Iterator[PathTriple] ={
    relationStore.findOutRelationsWithType(keys: _*)
      .map(rel=> PathTriple(mapNode(rel.from),mapRelation(rel),mapNode(rel.to)))
  }

  def getInRelationships(keys: (Long, Int)*): Iterator[PathTriple] = {
    relationStore.findInRelationsWithType(keys: _*)
      .map(rel => PathTriple(mapNode(rel.from), mapRelation(rel), mapNode(rel.to)))
  }

  def getOutRelationships(fromNodeId: Long, edgeType: Option[Int] = None): Iterator[PathTriple] = {
    relationStore.findOutRelations(fromNodeId, edgeType)
      .map(rel=> PathTriple(mapNode(rel.from),mapRelation(rel),mapNode(rel.to)))
  }
  def getInRelationships(toNodeId: Long, edgeType: Option[Int] = None): Iterator[PathTriple] = {
    relationStore.findInRelations(toNodeId, edgeType)
      .map(rel=> PathTriple(mapNode(rel.from),mapRelation(rel),mapNode(rel.to)))
  }

  def getOutRelationshipsBetween(fromNodeId: Long, toNodeId: Long,edgeType: Option[Int] = None): Iterator[PathTriple] = {
    relationStore.findOutRelationsBetween(fromNodeId,toNodeId,edgeType)
      .map(rel =>  PathTriple(nodeAt(rel.from).get, mapRelation(rel), nodeAt(rel.to).get))
  }

  def getInRelationshipsBetween(toNodeId: Long, fromNodeId: Long,edgeType: Option[Int] = None): Iterator[PathTriple] = {
    relationStore.findInRelationsBetween(toNodeId, fromNodeId,edgeType)
      .map(rel => PathTriple(nodeAt(rel.from).get, mapRelation(rel), nodeAt(rel.to).get))
  }

  override def deleteNodesSafely(nodesIDs: Iterator[LynxId], forced: Boolean): Unit = {
    val ids = nodesIDs.toSet
    if(ids.nonEmpty){
      val affectedRelationships = ids.map(id => getOutRelationships(id.value.asInstanceOf[Long]).++(getInRelationships(id.value.asInstanceOf[Long])))
        .reduce(_.++(_)).map(x => x.storedRelation)
      if (affectedRelationships.nonEmpty) {
        if (forced)
          this.write.deleteRelations(affectedRelationships.map(_.id))
        else
          throw org.grapheco.lynx.runner.ConstrainViolatedException(s"deleting referred nodes")
      }
      this.write.deleteNodes(ids.toSeq)
    }
  }

  def getRelationshipsByNode(lynxNode: LynxNode, relationshipTypes: Seq[String], direction: SemanticDirection): Iterator[PathTriple] = {
    val nodeId = lynxNode.id.value.asInstanceOf[Long]
    if(relationshipTypes.nonEmpty){
      val result = direction match {
        case BOTH => relationshipTypes.map(relTypeNameToId(_)).map(relTypeId => getOutRelationships(nodeId, relTypeId) ++ getInRelationships(nodeId, relTypeId))
          .reduceOption(_ ++ _)
        case OUTGOING => relationshipTypes.map(relTypeNameToId(_)).map(relTypeId => getOutRelationships(nodeId, relTypeId)).reduceOption(_ ++ _)
        case INCOMING => relationshipTypes.map(relTypeNameToId(_)).map(relTypeId => getInRelationships(nodeId, relTypeId)).reduceOption(_ ++ _)
      }
      result.getOrElse(Iterator.empty)
    }else{
      direction match {
        case BOTH => getOutRelationships(nodeId) ++ getInRelationships(nodeId)
        case OUTGOING => getOutRelationships(nodeId)
        case INCOMING => getInRelationships(nodeId)
      }
    }
  }

  override def paths(startNodeFilter: NodeFilter,
                     relationshipFilter: RelationshipFilter,
                     endNodeFilter: NodeFilter,
                     direction: SemanticDirection,
                     upperLimit: Int,
                     lowerLimit: Int): Iterator[LynxPath] = {
    var relTypeIdMaybe: Option[Int] = None
    if(relationshipFilter.types.nonEmpty){
      relTypeIdMaybe = relationStore.getRelationTypeId(relationshipFilter.types.head.value)
      if (relTypeIdMaybe.isEmpty) return None.iterator // non-exsiting rel type
    }
    if(startNodeFilter.properties.isEmpty){
      if(relTypeIdMaybe.isEmpty){
        if(upperLimit == lowerLimit && upperLimit == 1){
          relationStore.allRelations(true).map(s=> PathTriple(nodeAt(s.from).get, mapRelation(s), nodeAt(s.to).get))
            .map(_.toLynxPath).filter(p=>startNodeFilter.matches(p.startNode.get) && endNodeFilter.matches(p.endNode.get))
        }else{
          val originStations = nodes(startNodeFilter)
          val result = originStations.toParArray.flatMap { originStation =>
            val firstStop = expandNonStop(originStation, relationshipFilter, direction, lowerLimit)
            val leftSteps = Math.min(upperLimit, 100) - lowerLimit // TODO set a super upperLimit
            val result = firstStop.toParArray.flatMap(p => extendPath(p, relationshipFilter, direction, leftSteps))
            result
          }
          if (endNodeFilter.labels.isEmpty) {
            return result.toIterator
          }
          val fResult = result.filter(p => endNodeFilter.matches(p.endNode.get)).toIterator
          fResult
        }
      }else{
        relationStore.getRelationsByRelationType(relTypeIdMaybe.get)// TODO as relations can only own one type, use relationshipFilter.type instead
          .map(s => PathTriple(nodeAt(s.from).get, mapRelation(s), nodeAt(s.to).get))
          .map(_.toLynxPath)
          .filter(p=>startNodeFilter.matches(p.startNode.get) && endNodeFilter.matches(p.endNode.get))
      }
    }else{
      val originStations: Iterator[LynxNode] = nodes(startNodeFilter)
      logger.info(startNodeFilter)
      if (!endNodeFilter.properties.isEmpty) {
        if (upperLimit == lowerLimit) {
          return expandByStop(startNodeFilter, endNodeFilter, relationshipFilter, direction, upperLimit)
        }
        val leftPaths = originStations.flatMap(originStation => expandNonStop(originStation, relationshipFilter, direction, lowerLimit)).toList
        val leftSteps = Math.min(upperLimit, 100) - lowerLimit
        return extendPathByStop(leftPaths, relationshipFilter, endNodeFilter, direction, leftSteps)
      }
      val result = originStations.toParArray.flatMap { originStation =>
        val firstStop = expandNonStop(originStation, relationshipFilter, direction, lowerLimit)
        val leftSteps = Math.min(upperLimit, 100) - lowerLimit // TODO set a super upperLimit
        val result = firstStop.toParArray.flatMap(p => extendPath(p, relationshipFilter, direction, leftSteps))
        result
      }
      if (endNodeFilter.labels.isEmpty) {
        return result.toIterator
      }
      val fResult = result.filter(p => endNodeFilter.matches(p.endNode.get)).toIterator
      fResult
    }

  } // path：The newly added node cannot be an existing node!!!

  override def varExpand(start: LynxNode,
                         relationshipFilter: RelationshipFilter,
                         direction: SemanticDirection,
                         upperLimit: Int,
                         lowerLimit: Int): Iterator[LynxPath] = {
    val firstStop = expandNonStop(start, relationshipFilter, direction, lowerLimit)
    val leftSteps = Math.min(upperLimit, 100) - lowerLimit // TODO set a super upperLimit
    val result = firstStop.toParArray.flatMap(p => extendPath(p, relationshipFilter, direction, leftSteps))
    val fresult = result.toIterator
    fresult
  }

  def extendPathByStop(paths: List[LynxPath], relationshipFilter: RelationshipFilter, endNodeFilter: NodeFilter, direction: SemanticDirection, steps: Int): Iterator[LynxPath] = {
    val reversal_direction = direction match {
      case BOTH => BOTH
      case INCOMING => OUTGOING
      case OUTGOING => INCOMING
    }
    if(paths.isEmpty){
      return Iterator.empty
    }
    val endNodeIds: List[LynxId] = nodes(endNodeFilter).toList.map(_.id)

    val rightPaths: Seq[LynxPath] = ParallelCollection.parallelMap(endNodeIds)(endNodeId => {
      expand(endNodeId, relationshipFilter, reversal_direction).map(_.toLynxPath)
        .flatMap(extendPath(_, relationshipFilter, reversal_direction, steps - 1))
        .map(_.reversed)
    }).flatMap(path => path)

    val rightMapList: Map[LynxId, Seq[(LynxId, LynxPath)]] = rightPaths.map(p=>(p.startNode.get.id,p)).groupBy(_._1)
    val rightMap: TrieMap[LynxId, Seq[LynxPath]] = TrieMap(
      rightMapList.map{ case(key, parSeq) => key -> parSeq.map(_._2).toList}.toList:_ *
    )

    val resultPaths = ParallelCollection.parallelMap(paths)(path =>{
      val leftNode: LynxNode = path.endNode.get
      val ListPath1 = {
        if(endNodeIds.contains(leftNode.id))  List(path)
        else List.empty[LynxPath]
      }
      val rightLynxPaths = rightMap.get(leftNode.id)
      if (rightLynxPaths.nonEmpty)
        rightLynxPaths.get.map(_.connectLeft(path)) ++ ListPath1
      else
        List.empty[LynxPath] ++ ListPath1
    }).flatMap(x=>x)
    resultPaths.toIterator
  }

  override def expand(nodeId: LynxId, direction: SemanticDirection): Iterator[PathTriple] = {
    direction match {
      case BOTH => getOutRelationships(nodeId.value.asInstanceOf[Long]).++(getInRelationships(nodeId.value.asInstanceOf[Long]).map(_.revert))
      case INCOMING => getInRelationships(nodeId.value.asInstanceOf[Long]).map(_.revert)
      case OUTGOING => getOutRelationships(nodeId.value.asInstanceOf[Long])
    }
  }

  override def expand(id: LynxId, filter: RelationshipFilter, direction: SemanticDirection): Iterator[PathTriple] = {
    val relType:Option[Int] = {
      if(filter.types.isEmpty){
        None
      }else{
        Some(relationStore.getRelationTypeId(filter.types.head.value).getOrElse(return None.iterator))
      }
    }
    direction match {
      case BOTH => getOutRelationships(id.value.asInstanceOf[Long],relType )
        .++(getInRelationships(id.value.asInstanceOf[Long], relType).map(_.revert))
      case INCOMING => getInRelationships(id.value.asInstanceOf[Long], relType).map(_.revert)
      case OUTGOING => getOutRelationships(id.value.asInstanceOf[Long], relType)
    }
  }

  override def expand(nodeId: LynxId, relationshipFilter: RelationshipFilter, endNodeFilter: NodeFilter, direction: SemanticDirection): Iterator[PathTriple] = {
    if(indexManager.findIndexHandler(endNodeFilter.labels, endNodeFilter.properties.keys.toSet, true).nonEmpty){
      direction match {
        case BOTH =>
          nodes(endNodeFilter).map(endNode => {
            getOutRelationshipsBetween(nodeId.value.asInstanceOf[Long]
              , endNode.id.value.asInstanceOf[Long]
              , relationStore.getRelationTypeId(relationshipFilter.types.head.value))
              .++(getInRelationshipsBetween(nodeId.value.asInstanceOf[Long]
                , endNode.id.value.asInstanceOf[Long]
                , relationStore.getRelationTypeId(relationshipFilter.types.head.value)).map(_.revert))
          }).flatMap(x => x)
        case INCOMING =>
          nodes(endNodeFilter).map(endNode => {
            getInRelationshipsBetween(nodeId.value.asInstanceOf[Long]
              , endNode.id.value.asInstanceOf[Long]
              , relationStore.getRelationTypeId(relationshipFilter.types.head.value)).map(_.revert)
          }).flatMap(x => x)
        case OUTGOING =>
          nodes(endNodeFilter).map(endNode => {
            getOutRelationshipsBetween(nodeId.value.asInstanceOf[Long]
              , endNode.id.value.asInstanceOf[Long]
              , relationStore.getRelationTypeId(relationshipFilter.types.head.value))
          }).flatMap(x => x)
      }
    }else{
      expand(nodeId: LynxId, relationshipFilter: RelationshipFilter, direction: SemanticDirection)
        .filter(p=>{
          nodeAt(p.endNode.id.value.asInstanceOf[Long]).forall(endNodeFilter.matches(_))
        })
        .map(rel=>PathTriple(nodeAt(rel.startNode.id.value.asInstanceOf[Long]).get, rel.storedRelation, nodeAt(rel.endNode.id.value.asInstanceOf[Long]).get))
    }
  }
  //TODO steps<3, endNodeFilter check cycle
  def expandByStop(startNodeFilter: NodeFilter, endNodeFilter: NodeFilter, relationshipFilter: RelationshipFilter, direction: SemanticDirection, steps: PropertyId): Iterator[LynxPath] ={
    if(steps<2){
      nodes(startNodeFilter).flatMap(start=>expandNonStop(start, relationshipFilter, direction, steps))
        .filter(p=>endNodeFilter.matches(p.endNode.get))
    }else{
      val reversal_direction = direction match {
        case BOTH => BOTH
        case INCOMING => OUTGOING
        case OUTGOING => INCOMING
      }
      val leftSteps = {if(steps%2==1) Math.abs(steps/2)+1 else Math.abs(steps/2)}
      val rightSteps = Math.abs(steps/2)

      val leftPaths = nodes(startNodeFilter).toParArray.flatMap(start=>expandNonStop(start, relationshipFilter, direction, leftSteps))
      val rightPaths = nodes(endNodeFilter).toParArray.flatMap(end=>expandNonStop(end, relationshipFilter, reversal_direction, rightSteps)).map(_.reversed)

      val rightMap = rightPaths.map(p=>(p.startNode.get.id,p)).toList.groupBy(_._1).mapValues(_.map(_._2))
      //TODO Add Determine if there are duplicate nodes on a LynxPath
      val resultPaths = leftPaths.flatMap(path=>{
        val leftNode: LynxNode = path.endNode.get
        if (rightMap.get(leftNode.id).nonEmpty) {
          rightMap.get(leftNode.id).get.map(_.connectLeft(path))
        }else{
          List.empty[LynxPath]
        }
      })
      resultPaths.toIterator
    }
  }

  override def expandNonStop(start: LynxNode, relationshipFilter: RelationshipFilter, direction: SemanticDirection, steps: PropertyId): Iterator[LynxPath] = {
    if (steps < 0) return Iterator(LynxPath.EMPTY)
    if (steps == 0) return Iterator(LynxPath.startPoint(start))
    // TODO check cycle
    expand(start.id, relationshipFilter, direction).toParArray
      .flatMap { triple =>
        expandNonStop(triple.endNode, relationshipFilter, direction, steps - 1)
          .filterNot(p => {
            if(p.elements.length==1) false else
            p.nodeIds.contains(triple.startNode.id)
          })
          .map {
            _.connectLeft(triple.toLynxPath)
          }
      }.toIterator
  }

  override def extendPath(path: LynxPath, relationshipFilter: RelationshipFilter, direction: SemanticDirection, steps: Int): Iterator[LynxPath] = {
    if (path.isEmpty || steps <= 0) return Iterator(path)
    Iterator(path) ++
      (expand(path.endNode.get.id, relationshipFilter, direction)
        .toParArray
        .filterNot(tri => path.nodeIds.contains(tri.endNode.id))
        .map(_.toLynxPath)
        .map(_.connectLeft(path)).flatMap(p => extendPath(p, relationshipFilter, direction, steps - 1)).toIterator)
  }

  def deleteRelationsByType(relType: String): Unit = {
    val relTypeIdOp = relationStore.getRelationTypeId(relType)
    if(relTypeIdOp.nonEmpty){
      val relTypeId = relTypeIdOp.get
      val iterIds = relationStore.getRelationIdsByRelationType(relTypeId)
      val idArray = new ArrayBuffer[Long]()
      while (iterIds.hasNext){
        idArray.append(iterIds.next())
        //TODO batch size can be configured
        if(idArray.length == 800000){
          relationStore.deleteRelationType(idArray)
          idArray.clear()
        }
      }
      if(idArray.length > 0){
        relationStore.deleteRelationType(idArray)
      }
      val typeCount = statisticsStore.getRelationTypeCount(relTypeId).getOrElse(0L)
      statisticsStore.updateTask.decreaseRelationLabelCount(relTypeId, typeCount)
      statisticsStore.updateTask.decreaseRelations(typeCount)
      relationStore.deleteRelationByTypeId(relTypeId)
    }

  }

  /**
   * Return all relationships as PathTriple.
   *
   * @return An Iterator of PathTriple
   */
  override def relationships(): Iterator[PathTriple] =
    relationStore.allRelations().map(rel => PathTriple(nodeAt(rel.from).get, mapRelation(rel), nodeAt(rel.to).get))

  private val _writeTask: WriteTask = new WriteTask {

    override def createElements[T](nodesInput: Seq[(String, NodeInput)],
                                   relationshipsInput: Seq[(String, RelationshipInput)],
                                   onCreated: (Seq[(String, LynxNode)], Seq[(String, LynxRelationship)]) => T): T = {
      val nodesMap: Map[String, PandaNode] = nodesInput
        .map { case (valueName, input) => valueName ->
          PandaNode(nodeStore.newNodeId(), input.labels, input.props.map(kv => (kv._1.value, kv._2)))
        }.toMap

      def localNodeRef(ref: NodeInputRef): LynxNodeId = ref match {
        case StoredNodeInputRef(id) => id
        case ContextualNodeInputRef(valueName) => nodesMap(valueName).id
      }

      val relationshipsMap: Map[String, PandaRelationship] = relationshipsInput.map {
        case (valueName, input) =>
          valueName -> PandaRelationship(relationStore.newRelationId(), localNodeRef(input.startNodeRef).value,
            localNodeRef(input.endNodeRef).value, input.types.headOption, input.props.map(kv => (kv._1.value, kv._2)))
      }.toMap

      nodesMap.foreach {
        node => addNode(Some(node._2.longId), node._2.labels.map(_.value), node._2.props.toMap.mapValues(_.value))
      }

      relationshipsMap.foreach {
        rel => addRelation(Some(rel._2.id.toLynxInteger.value), rel._2.relationType.get.value, rel._2.startId, rel._2.endId, rel._2.properties.mapValues(_.value))
      }
      onCreated(nodesMap.toSeq, relationshipsMap.toSeq)
    }

    override def deleteRelations(ids: Iterator[LynxId]): Unit = {
      val idArray = new ArrayBuffer[LynxId]()
      while (ids.hasNext){
        idArray.append(ids.next())
        //TODO Batch size can be configured
        if(idArray.length == 800000){
          deleteRelations(idArray)
          idArray.clear()
        }
      }
      if(idArray.length > 0){
        deleteRelations(idArray)
      }
    }

    private def deleteRelations(ids: Seq[LynxId]): Unit = {
      ids.foreach { id =>
        try {
          statisticsStore.updateTask.decreaseRelationLabelCount(relationStore.getRelationById(id.value.asInstanceOf[Long]).get.typeId, 1)
          statisticsStore.updateTask.decreaseRelations(1)
        } catch {
          case e: NoSuchElementException => throw new RelationshipNotFoundException(e.getMessage)
        }
      }
      relationStore.deleteRelations(ids.map(_.value.asInstanceOf[Long]))
    }

    //TODO PDBMetaData information update
    override def deleteNodes(ids: Seq[LynxId]): Unit = {
      var labelIds: Array[Int] = null
      ids.foreach { id =>
        try{
          val node = nodeStore.getNodeById(id.value.asInstanceOf[Long]).get
          labelIds = node.labelIds
          indexManager.getIndexHandlerOfLabels(labelIds.map(nodeStore.getLabelName(_).get))
            .foreach(indexHandler=>{
              val propertyId = indexHandler.getPropId
              if(node.props.keys.toSeq.contains(propertyId))
                indexHandler.deleteIndex(node.props.get(propertyId).get, id.value.asInstanceOf[Long])
            })
          statisticsStore.updateTask.decreaseNodes(1)
        } catch {
          case e: NoSuchElementException => throw new org.grapheco.pandadb.exception.NodeNotFoundException(e.getMessage)
        }
        labelIds.foreach { labelId => statisticsStore.updateTask.decreaseNodeLabelCount(labelId, 1) }
      }
      nodeStore.deleteNodes(ids.map(_.value.asInstanceOf[Long]).iterator)
    }

    override def setNodesProperties(nodeIds: Iterator[LynxId], data: Array[(LynxPropertyKey, LynxValue)], cleanExistProperties: Boolean): Iterator[Option[LynxNode]] =
      nodeIds.map {
        id =>
          val node = nodeStore.getNodeById(id.value.asInstanceOf[Long])
          if(node.nonEmpty){
            val labelIds = node.get.labelIds
            if (cleanExistProperties) nodeStore.nodeRemoveAllProperties(node.get.id, Some(labelIds))
            val labels = labelIds.map(nodeStore.getLabelName(_).get)
            indexManager.getIndexHandlerOfLabels(labels)
              .foreach(indexHandler=>{
                val propertyId = indexHandler.getPropId
                data.foreach(kv => {
                  if(nodePropNameToId(kv._1.value).get==propertyId){
                    indexHandler.updateIndex(node.get.props.get(propertyId).get, id.value.asInstanceOf[Long], BaseSerializer.encodeAny(kv._2.value))
                  }
                })
              })
            data.foreach { case (key, value) =>
              nodeStore.nodeSetProperty(id.toLynxInteger.value, nodePropNameToId(key.value).get, value.value)
            }
          }
          nodeStore.getNodeById(id.toLynxInteger.v).map(mapNode) //TODO remove redundant ops.
      }

    override def setNodesLabels(nodeIds: Iterator[LynxId], labels: Array[LynxNodeLabel]): Iterator[Option[LynxNode]] = {
      val nodeIDArray: Array[LynxId] = nodeIds.toArray
      nodeIDArray.map(lynxNodeId =>
        {
          val nodeId: Long = lynxNodeId.value.asInstanceOf[Long]
          val node = nodeStore.getNodeById(nodeId)
          if(node.nonEmpty){
            indexManager.getIndexHandlerOfLabels(labels.map(_.value))
              .foreach(indexHandler=>{
                val propertyId = indexHandler.getPropId
                if(node.get.props.keys.toSeq.contains(propertyId)){
                  indexHandler.indexNode((node.get.props.get(propertyId).get, nodeId))
                }
              })
          }
          labels.foreach(lynxNodeLabel => {
              val labelId: Int = nodeLabelNameToId(lynxNodeLabel.value).get
              statisticsStore.updateTask.increaseNodeLabelCount(labelId, nodeStore.nodeAddLabel(lynxNodeId.toLynxInteger.value, labelId))
            }
          )
          nodeStore.getNodeById(lynxNodeId.toLynxInteger.value).map(mapNode)
        }
      ).toIterator
    }

    override def setRelationshipsProperties(relationshipIds: Iterator[LynxId], data: Array[(LynxPropertyKey, LynxValue)], cleanExistProperties: Boolean): Iterator[Option[LynxRelationship]] = relationshipIds.map {
      id =>
        val lid = id.toLynxInteger.value
        if (cleanExistProperties) relationStore.relationRemoveAllProperties(lid)
        data.foreach { case (key, value) =>
          relationStore.relationSetProperty(lid, relPropNameToId(key.value).get, value.value) //TODO share relationLabelStore.getTypeId(relationId)
        }
        relationStore.getRelationById(lid).map(mapRelation)
    }


    override def setRelationshipsType(relationshipIds: Iterator[LynxId], typeName: LynxRelationshipType): Iterator[Option[LynxRelationship]] = {
      val relationshipIdArray: Array[LynxId] = relationshipIds.toArray
      relationshipIdArray.map {
        id =>
          val typeId = relTypeNameToId(typeName.value).get
          val oldTypeId = relationStore.getRelationTypeIdByID(id.value.asInstanceOf[Long]).get
          relationStore.relSetType(id.toLynxInteger.value, typeId)
          statisticsStore.updateTask.decreaseRelationLabelCount(oldTypeId, 1)
          statisticsStore.updateTask.increaseRelationTypeCount(typeId, 1)
          relationStore.getRelationById(id.toLynxInteger.value).map(mapRelation)
      }
    }.toIterator

    override def removeNodesProperties(nodeIds: Iterator[LynxId], data: Array[LynxPropertyKey]): Iterator[Option[LynxNode]] = nodeIds.map {
      id =>
        data.foreach { key =>
          nodeStore.nodeRemoveProperty(id.toLynxInteger.value, nodePropNameToId(key.value).get)
        }
        nodeStore.getNodeById(id.toLynxInteger.v).map(mapNode)
    }

    override def removeNodesLabels(nodeIds: Iterator[LynxId], labels: Array[LynxNodeLabel]): Iterator[Option[LynxNode]] = {
      val nodeIdsArray:Array[LynxId] = nodeIds.toArray
      nodeIdsArray.map {
      id =>
        labels.foreach { label =>
          val labelId = nodeLabelNameToId(label.value).get
          statisticsStore.updateTask.decreaseNodeLabelCount(labelId, nodeStore.nodeRemoveLabel(id.toLynxInteger.value, labelId))
        }
        nodeStore.getNodeById(id.toLynxInteger.v).map(mapNode)
    }
    }.toIterator

    override def removeRelationshipsProperties(relationshipIds: Iterator[LynxId], data: Array[LynxPropertyKey]): Iterator[Option[LynxRelationship]] = relationshipIds.map {
      id =>
        data.foreach { key =>
          relationStore.relationRemoveProperty(id.toLynxInteger.value, relPropNameToId(key.value).get)
        }
        relationStore.getRelationById(id.toLynxInteger.value).map(mapRelation)
    }

    override def removeRelationshipsType(relationshipIds: Iterator[LynxId], typeName: LynxRelationshipType): Iterator[Option[LynxRelationship]] = {
      val relationshipIdArray: Array[LynxId] = relationshipIds.toArray
      relationshipIdArray.map {
        id =>
          val typeId = relTypeNameToId(typeName.value).get
          relationStore.relRemoveType(id.toLynxInteger.value, typeId)
          statisticsStore.updateTask.decreaseRelationLabelCount(typeId, 1)
          statisticsStore.updateTask.decreaseRelations(1)
          relationStore.getRelationById(id.toLynxInteger.value).map(mapRelation)
      }
    }.toIterator

    /**
     * Commit write tasks. It is called at the end of the statement.
     *
     * @return Is it successful?
     */
    override def commit: Boolean = {
      // need flush?
      true
    }

    override def updateNode(lynxId: LynxId, labels: Seq[LynxNodeLabel], props: Map[LynxPropertyKey, LynxValue]): Option[LynxNode] = {
      labels.foreach(lynxNodeLabel => {
        val labelId: Int = nodeLabelNameToId(lynxNodeLabel.value).get
        statisticsStore.updateTask.increaseNodeLabelCount(labelId, nodeStore.nodeAddLabel(lynxId.toLynxInteger.value, labelId))
      }
      )

      props.foreach {
        case (key, value) =>
        nodeStore.nodeSetProperty(lynxId.toLynxInteger.value, nodePropNameToId(key.value).get, value.value)
      }
      nodeStore.getNodeById(lynxId.toLynxInteger.value).map(mapNode)

    }

    override def updateRelationShip(lynxId: LynxId, props: Map[LynxPropertyKey, LynxValue]): Option[LynxRelationship] = {
      props.foreach { case (key, value) =>
        relationStore.relationSetProperty(lynxId.toLynxInteger.value, relPropNameToId(key.value).get,value.value )
      }
      relationStore.getRelationById(lynxId.toLynxInteger.value).map(mapRelation)
    }
  }
  getFunctionsClass.foreach(runner.registerAnnotatedClass(_))
  if (! databaseName.eq("system")) {
    runner.registerAnnotatedClass(classOf[FullTextIndexFunctions])
  }
  def registerAnnotatedClassWithTransaction(clazz: Any): Unit = runner.registerAnnotatedClassWithGraphModel(clazz)

  def cypher(query: String, param: Map[String, Any] = Map.empty[String, Any]): LynxResult = {
    try {
      runner.run(query, param)
    } catch {
      case e: SyntaxErrorException => throw new UnsupportedSyntaxException(e.msg)
    }
  }

  //  TODO
  def schemaStatics(): Map[String, Map[String, Long]] = {
    val nodeMap: Map[String, Long] = statisticsStore.getNodeLabelNameCountMap
    val relMap: Map[String, Long] = statisticsStore.getRelationTypeNameCountMap
    val blobCount: Long = statisticsStore.blobCount
    val nodePropMap: Map[String, Long] = statisticsStore.getNodePropCountByName
    val relPropMap: Map[String, Long] = statisticsStore.getRelPropCountByName
    Map("nodeMap" -> nodeMap, "relMap" -> relMap, "blobCount" -> Map("blobCount" -> blobCount), "nodePropMap" -> nodePropMap
      , "relPropMap" -> relPropMap)
  }

  override def statistics: Statistics = new Statistics {
    override def numNode: Long = {
      statisticsStore.nodeCount
    }

    override def numNodeByLabel(labelName: LynxNodeLabel): Long = {
      statisticsStore.getNodeLabelCountByName(labelName.value).getOrElse(0)
    }

    override def numNodeByProperty(labelName: LynxNodeLabel, propertyName: LynxPropertyKey, value: LynxValue): Long = 0 //TODO impl!!

    override def numRelationship: Long = {
      statisticsStore.relationCount
    }

    override def numRelationshipByType(typeName: LynxRelationshipType): Long = {
      statisticsStore.getRelationTypeCountByName(typeName.value).getOrElse(0)
    }
  }

}
