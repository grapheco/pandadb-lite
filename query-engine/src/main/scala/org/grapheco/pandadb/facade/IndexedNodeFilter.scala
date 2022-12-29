package org.grapheco.pandadb.facade

import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.structural.{LynxNode, LynxNodeLabel, LynxPropertyKey, LynxRelationship, LynxRelationshipType}
import org.grapheco.pandadb.store.index.ESPropertyIndexManager
import org.grapheco.pandadb.store.node.StoredNodeWithProperty
import org.grapheco.pandadb.store.relationship.StoredRelationshipWithProperty

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 13:29 2022/11/2
 * @Modified By:
 */
trait IndexedFilter {
  def matches(node: LynxNode): Boolean
}

case class IndexedNodeFilter(labels: Seq[LynxNodeLabel], properties: Map[LynxPropertyKey, LynxValue]) extends IndexedFilter{
  override def matches(node: LynxNode): Boolean = labels.forall(node.labels.contains) &&
    properties.forall { case (propertyName, value) => node.property(propertyName).exists(value.equals) }
  val labelValues = labels.map(x=>x.value)
  val kvs = properties.map(x=>(x._1.value,x._2.value))
  def filteredNodesId(esPropertyIndexManager:ESPropertyIndexManager): Iterator[Long] = {
    var nodeIds:Iterator[Long] = null
    if(esPropertyIndexManager.hasIndex(labelValues,kvs.keys.toSeq)){
      nodeIds = esPropertyIndexManager.searchNodeIdsByIndex(labelValues,kvs)
    }
    nodeIds
  }
  def filteredNodes(esPropertyIndexManager:ESPropertyIndexManager): Iterator[StoredNodeWithProperty] = {
    var nodes:Iterator[StoredNodeWithProperty] = null
    if(esPropertyIndexManager.hasIndex(labelValues,kvs.keys.toSeq)){
      nodes = esPropertyIndexManager.searchNodesByIndex(labelValues,kvs)
    }
    nodes
  }
}

case class IndexedRelationshipFilter(rType: Seq[LynxRelationshipType], properties: Map[LynxPropertyKey, LynxValue]) extends IndexedFilter {
   def matches(relationship: LynxRelationship): Boolean = ((rType, relationship.relationType) match {
    case (Seq(), _) => true
    case (_, None) => false
    case (_, Some(typeName)) => rType==typeName
  }) && properties.forall { case (propertyName, value) => relationship.property(propertyName).exists(value.equals) }

  val typeNames = rType.map(x=>x.value)
  val kvs = properties.map(x=>(x._1.value,x._2.value))

  def filteredRelationshipsId(esPropertyIndexManager:ESPropertyIndexManager): Iterator[Long] = {
    var relaIds:Iterator[Long] = null

    if(esPropertyIndexManager.hasIndex(typeNames,kvs.keys.toSeq)){
      relaIds = esPropertyIndexManager.searchNodeIdsByIndex(typeNames,kvs)
    }
    relaIds
  }
  def filteredRelationships(esPropertyIndexManager:ESPropertyIndexManager): Iterator[StoredRelationshipWithProperty] = {

    var relationships:Iterator[StoredRelationshipWithProperty] = null
    if(esPropertyIndexManager.hasIndex(typeNames,kvs.keys.toSeq)){
      relationships = esPropertyIndexManager.searchRelationshipsByIndex(typeNames,kvs)
    }
    relationships
  }

  override def matches(node: LynxNode): Boolean = ???
}
