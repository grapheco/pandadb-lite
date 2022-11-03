package org.grapheco.pandadb.facade

import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.structural.{LynxNode, LynxNodeLabel, LynxPropertyKey, LynxRelationshipType}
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
  override def matches(node: LynxNode): Boolean = ???
  def filteredNodesId: Iterator[Long] = ???
  def filteredNodes: Iterator[StoredNodeWithProperty] = ???
}

case class IndexedRelationshipFilter(rType: LynxRelationshipType, properties: Map[LynxPropertyKey, LynxValue]) extends IndexedFilter {
  override def matches(node: LynxNode): Boolean = ???
  def filteredRelationshipsId: Iterator[Long] = ???
  def filteredRelationships: Iterator[StoredRelationshipWithProperty] = {
    val IndexedNodeFilter(Seq(LynxNodeLabel("Person")), Map(LynxPropertyKey("name") -> LynxValue("Aline")))
  }
}
