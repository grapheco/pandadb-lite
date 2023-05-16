package org.grapheco.pandadb.store.index

import org.grapheco.pandadb.store.node.StoredNodeWithProperty
import org.grapheco.pandadb.store.relationship.StoredRelationshipWithProperty

import scala.concurrent.Future

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 16:10 2022/10/21
 * @Modified By:
 */

trait PropertyIndexManager {
  // build index
  def buildNodeIndex(label: String, propertyName: String): Future[Boolean]

  def buildNodeIndex(labelId: Int, propertyId: Int): Future[Boolean]

  def buildRelationIndex(typeName: String, propertyName: String):Future[Boolean]

  def buildRelationIndex(typeId: Int, propertyId: Int):Future[Boolean]

  def hasIndex(labels: Seq[String], propertyNames: Seq[String]): Boolean

  def dropIndex(label: String, propertyNames: Seq[String]): Future[Boolean]

  def searchNodeIdsByIndex(label: Seq[String], properties: Map[String, Any]): Iterator[Long]

  def searchNodesByIndex(label: Seq[String], properties: Map[String, Any]): Iterator[StoredNodeWithProperty]

  def searchRelationshipIdsByIndex(typeName: Seq[String], properties: Map[String, Any]): Iterator[Long]

  def searchRelationshipsByIndex(typeName: Seq[String], properties: Map[String, Any]): Iterator[StoredRelationshipWithProperty]

}
