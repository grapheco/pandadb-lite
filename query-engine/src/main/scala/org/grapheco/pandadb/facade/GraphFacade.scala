package org.grapheco.pandadb.facade

import org.grapheco.lynx._
import org.grapheco.lynx.cypherplus.{CypherRunnerPlus, LynxBlob}
import org.grapheco.lynx.physical._
import org.grapheco.lynx.runner._
import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.composite.LynxList
import org.grapheco.lynx.types.structural._
import org.grapheco.pandadb.blob.{BlobId, BlobPointer, SBlobPointer}
import org.grapheco.pandadb.graph.{LynxNodeId, LynxRelationshipId, PandaNode, PandaRelationship}
import org.grapheco.pandadb.store.index.{ESClientAPI, ESPropertyIndexManager}
import org.grapheco.pandadb.store.meta.Statistics
import org.grapheco.pandadb.store.node._
import org.grapheco.pandadb.store.relationship._
import org.grapheco.pandadb.util.Logging
import org.opencypher.v9_0.expressions.SemanticDirection
import org.opencypher.v9_0.expressions.SemanticDirection.{BOTH, INCOMING, OUTGOING}

/**
 * @ClassName GraphFacade
 * @Description Needs further impl.
 * @Author huchuan
 * @Date 2022/3/24
 * @Version 0.1
 */
class GraphFacade(nodeStore: NodeStoreSPI,
                  relationStore: RelationStoreSPI,
                  statisticsImpl: Statistics,
                  onClose: => Unit,
                  esClientAPI: Option[ESClientAPI]=Option.empty
                 ) extends Logging with GraphModelPlusImpl {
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

  private def addNode(id: Option[Long], labels: Seq[String], nodeProps: Map[String, Any]): Long = {
    val nodeId = id.getOrElse(nodeStore.newNodeId())
    val labelIds = labels.map(nodeStore.addLabel).toArray
    val props = nodeProps.map(v => (nodeStore.addPropertyKey(v._1), v._2))
    nodeStore.addNode(nodeId, labelIds, props)
    statisticsImpl.increaseNodeCount(1)
    labelIds.foreach(statisticsImpl.increaseNodeLabelCount(_, 1))
    nodeId
  }

  private def addRelation(id: Option[Long], label: String, from: Long, to: Long, relProps: Map[String, Any]): Long = {
    val rid = id.getOrElse(relationStore.newRelationId())
    val labelId = relationStore.addRelationType(label)
    val props = relProps.map(v => (relationStore.addPropertyKey(v._1), v._2))
    relationStore.addRelation(rid, from, to, labelId, props)
    statisticsImpl.increaseRelationCount(1)
    statisticsImpl.increaseRelationTypeCount(labelId, 1)
    rid
  }

  protected def mapNode(node: StoredNode): PandaNode = {
    PandaNode(node.id,
      node.labelIds.map(mapLynxNodeLabel).toSeq,
      node.properties.toSeq.map {
        case (keyId, value) => value match {
          case sBlobPointer: SBlobPointer=>
            (mapLynxPropKeyOfNodes(keyId).value,LynxList(sBlobPointer.getBlob(node.id, nodeStore.getPropertyKeyName(keyId).get).map(LynxBlob).toList))
          case blobId:BlobId =>
            (mapLynxPropKeyOfNodes(keyId).value, LynxBlob(blobId.getBlob(node.id,blobId)))
          case blobIds:Array[BlobId]=>
            (mapLynxPropKeyOfNodes(keyId).value, LynxList(blobIds(0).getBlobs(node.id,blobIds.toIterator).map(LynxBlob).toList))
          case _ => (mapLynxPropKeyOfNodes(keyId).value, LynxValue(value))
        }
      })
  }

  protected def mapRelation(rel: StoredRelationship): PandaRelationship = {
    PandaRelationship(rel.id,
      rel.from, rel.to,
      relationStore.getRelationTypeName(rel.typeId).map(LynxRelationshipType),
      rel.properties.toSeq.map {
        case (keyId, value) => value match {
          case sBlobPointer: SBlobPointer =>
            (mapLynxPropKeyOfRelationships(keyId).value, LynxList(sBlobPointer.getBlob(rel.id, relationStore.getPropertyKeyName(keyId).get).map(LynxBlob).toList))
          case blobId: BlobId =>
            (mapLynxPropKeyOfNodes(keyId).value, LynxBlob(blobId.getBlob(rel.id, blobId)))
          case blobIds: Array[BlobId] =>
            (mapLynxPropKeyOfNodes(keyId).value, LynxList(blobIds(0).getBlobs(rel.id, blobIds.toIterator).map(LynxBlob).toList))
          case _ => (mapLynxPropKeyOfRelationships(keyId).value, LynxValue(value))
        }
      })
  }

  def nodeAt(id: Long): Option[PandaNode] = nodeStore.getNodeById(id).map(mapNode)

  def nodeAt(lynxId: LynxId): Option[PandaNode] = nodeAt(lynxId.toLynxInteger.value)

  def relationshipAt(id: Long): Option[PandaRelationship] = relationStore.getRelationById(id).map(mapRelation)

  def relationshipAt(lynxId: LynxId): Option[PandaRelationship] = relationshipAt(lynxId.toLynxInteger.value)

  implicit def lynxId2NodeId(lynxId: LynxId): LynxNodeId = LynxNodeId(lynxId.value.asInstanceOf[Long])

  implicit def lynxId2RelationshipId(lynxId: LynxId): LynxRelationshipId = LynxRelationshipId(lynxId.value.asInstanceOf[Long])

  private def deleteNodesNew(ids: Seq[LynxId]): Int = {
    val deleteNodeCount: Int = nodeStore.deleteNodes(ids.map(_.value.asInstanceOf[Long]).iterator)
    statisticsImpl.decreaseNodes(deleteNodeCount)
    ids.foreach { id =>
      val labelIds = nodeStore.getNodeById(id.value.asInstanceOf[Long]).get.labelIds
      labelIds.foreach { id => statisticsImpl.decreaseNodeLabelCount(id, 1) }
    }
    deleteNodeCount
  }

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

  def getESPropertyIndexManager(): ESPropertyIndexManager = {
    new ESPropertyIndexManager(nodeStore, relationStore, esClientAPI.orNull)
  }

  /*
  * Filter the nodes.
  * Returns: An iterator of filtered nodes.
  * */
  override def nodes(nodeFilter: NodeFilter): Iterator[LynxNode] = {
    //    1. extract the filter conditions from the nodeFilter
    //    2. Check whether the property is indexed.
    //    3. Use the funcs in ESPropertyIndexManager to retrieve the data from the ES.
    val label = nodeFilter.labels.map(x => x.value)
    val kvs = nodeFilter.properties.map(x => (x._1.value, x._2.value))
    var nodesIter: Iterator[LynxNode] = null
    if (getESPropertyIndexManager.hasIndex(label, kvs.keys.toSeq)) {
      nodesIter = getESPropertyIndexManager.searchNodesByIndex(label, kvs).map(mapNode)
    } else {
      nodesIter = nodes().filter(nodeFilter.matches)
    }
    nodesIter
  }


  override def relationships(relationshipFilter: RelationshipFilter): Iterator[PathTriple] = {
    //    same as nodes(filter)
    val typeNames = relationshipFilter.types.map(x => x.value)
    val kvs = relationshipFilter.properties.map(x => (x._1.value, x._2.value))

    var relationshipsIter: Iterator[PathTriple] = null
    if (getESPropertyIndexManager.hasIndex(typeNames, kvs.keys.toSeq)) {
      relationshipsIter = getESPropertyIndexManager.searchRelationshipsByIndex(typeNames, kvs)
        .map(rel => PathTriple(nodeAt(rel.from).get, mapRelation(rel), nodeAt(rel.to).get))
    } else {
      relationshipsIter = relationships().filter(f => relationshipFilter.matches(f.storedRelation))
    }
    relationshipsIter  }

  def getRelationships(fromNodeId: Long, edgeType: Option[Int] = None): Iterator[PathTriple] = {
    relationStore.findOutRelations(fromNodeId, edgeType)
      .map(rel => PathTriple(nodeAt(rel.from).get, mapRelation(rel), nodeAt(rel.to).get))
  }

  override def expand(nodeId: LynxId, direction: SemanticDirection): Iterator[PathTriple] = {
    (direction match {
      case BOTH => getRelationships(nodeId.value.asInstanceOf[Long]).flatMap(item =>
        Seq(item, item.revert))
      case INCOMING => getRelationships(nodeId.value.asInstanceOf[Long]).map(_.revert)
      case OUTGOING => getRelationships(nodeId.value.asInstanceOf[Long])
    }).filter(_.startNode.id == nodeId)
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
      ids.foreach { id =>
        relationStore.deleteRelation(id.value.asInstanceOf[Long])
        statisticsImpl.decreaseRelationLabelCount(relationStore.getRelationById(id.value.asInstanceOf[Long]).get.typeId, 1)
      }
      statisticsImpl.decreaseRelations(ids.size)
    }

    override def deleteNodes(ids: Seq[LynxId]): Unit = {
      val deleteNodeCount:Int = nodeStore.deleteNodes(ids.map(_.value.asInstanceOf[Long]).iterator)
      statisticsImpl.decreaseNodes(deleteNodeCount)
      ids.foreach { id =>
        val labelIds = nodeStore.getNodeById(id.value.asInstanceOf[Long]).get.labelIds
        labelIds.foreach { id => statisticsImpl.decreaseNodeLabelCount(id, 1) }
      }
    }

    override def setNodesProperties(nodeIds: Iterator[LynxId], data: Array[(LynxPropertyKey, Any)], cleanExistProperties: Boolean): Iterator[Option[LynxNode]] = nodeIds.map {
      id =>
        data.foreach { case (key, value) =>
          nodeStore.nodeSetProperty(id.toLynxInteger.value, nodePropNameToId(key.value).get, value)
        }
        nodeStore.getNodeById(id.toLynxInteger.v).map(mapNode)
    }

    override def setNodesLabels(nodeIds: Iterator[LynxId], labels: Array[LynxNodeLabel]): Iterator[Option[LynxNode]] = {
      val nodeIDArray: Array[LynxId] = nodeIds.toArray
      nodeIDArray.map(lynxNodeId => {
        labels.foreach(lynxNodeLabel => {
          val labelId: Int = nodeLabelNameToId(lynxNodeLabel.value).get
          statisticsImpl.increaseNodeLabelCount(labelId, nodeStore.nodeAddLabel(lynxNodeId.toLynxInteger.value, labelId))
        }
        )
        nodeStore.getNodeById(lynxNodeId.toLynxInteger.value).map(mapNode)
      }
      ).toIterator
    }


    override def setRelationshipsProperties(relationshipIds: Iterator[LynxId], data: Array[(LynxPropertyKey, Any)]): Iterator[Option[LynxRelationship]] = relationshipIds.map {
      id =>
        data.foreach { case (key, value) =>
          relationStore.relationSetProperty(id.toLynxInteger.value, relPropNameToId(key.value).get, value)
        }
        relationStore.getRelationById(id.toLynxInteger.value).map(mapRelation)
    }


    override def setRelationshipsType(relationshipIds: Iterator[LynxId], typeName: LynxRelationshipType): Iterator[Option[LynxRelationship]] = {
      val relationshipIdArray: Array[LynxId] = relationshipIds.toArray
      relationshipIdArray.map {
        id =>
          val typeId = relTypeNameToId(typeName.value).get
          val res = relationStore.relSetType(id.toLynxInteger.value, typeId)
          if (!res.isEmpty) {
            statisticsImpl.decreaseRelationLabelCount(res(0), 1)
            statisticsImpl.increaseRelationTypeCount(typeId, 1)
          }
          relationStore.getRelationById(id.toLynxInteger.value).map(mapRelation)
      }
    }.toIterator

    override def removeNodesProperties(nodeIds: Iterator[LynxId], data: Array[LynxPropertyKey]): Iterator[Option[LynxNode]] = nodeIds.map {
      id =>
        data.foreach { key =>
          nodeStore.nodeRemoveProperty(id.toLynxInteger.value, nodeLabelNameToId(key.value).get)
        }
        nodeStore.getNodeById(id.toLynxInteger.v).map(mapNode)
    }

    override def removeNodesLabels(nodeIds: Iterator[LynxId], labels: Array[LynxNodeLabel]): Iterator[Option[LynxNode]] = {
      val nodeIdsArray: Array[LynxId] = nodeIds.toArray
      nodeIdsArray.map {
        id =>
          labels.foreach { label =>
            val labelId = nodeLabelNameToId(label.value).get
            statisticsImpl.decreaseNodeLabelCount(labelId, nodeStore.nodeRemoveLabel(id.toLynxInteger.value, labelId))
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
          val decreaseTypeCount = relationStore.relRemoveType(id.toLynxInteger.value, typeId)
          if (0 != decreaseTypeCount) {
            statisticsImpl.decreaseRelationLabelCount(typeId, decreaseTypeCount)
            statisticsImpl.decreaseRelations(decreaseTypeCount)
          }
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
        statisticsImpl.increaseNodeLabelCount(labelId, nodeStore.nodeAddLabel(lynxId.toLynxInteger.value, labelId))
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
        relationStore.relationSetProperty(lynxId.toLynxInteger.value, relPropNameToId(key.value).get, value.value)
      }
      relationStore.getRelationById(lynxId.toLynxInteger.value).map(mapRelation)
    }
  }

  private val runner: CypherRunnerPlus = new CypherRunnerPlus(this)

  def cypher(query: String, param: Map[String, Any] = Map.empty[String, Any]): LynxResult = runner.run(query, param)

  def close(): Unit = {
    nodeStore.close()
    relationStore.close()
    statisticsImpl.flush()
    statisticsImpl.close()
  }

  def getStatistics: Statistics = statisticsImpl

  override def statistics: org.grapheco.lynx.runner.Statistics = new org.grapheco.lynx.runner.Statistics {
    override def numNode: Long = statisticsImpl.nodeCount

    override def numNodeByLabel(labelName: LynxNodeLabel): Long = statisticsImpl.getNodeLabelCountByName(labelName.value).getOrElse(0)

    override def numNodeByProperty(labelName: LynxNodeLabel, propertyName: LynxPropertyKey, value: LynxValue): Long = {
      nodes(NodeFilter(Seq(labelName), Map(propertyName -> value))).length
    }

    override def numRelationship: Long = statisticsImpl.relationCount

    override def numRelationshipByType(typeName: LynxRelationshipType): Long = statisticsImpl.getRelationTypeCountByName(typeName.value).getOrElse(0)
  }
}
