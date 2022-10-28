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

  def hasIndex(label: String, propertyName: String): Boolean

  def dropIndex(label: String, propertyName: String): Future[Boolean]

  def searchNodeIdsByIndex(label: String, propertyName: String, propertyValue: Any): Iterator[Long]

  def searchNodesByIndex(label: String, propertyName: String, propertyValue: Any): Iterator[StoredNodeWithProperty]

  def searchRelationshipIdsByIndex(typeName: String, propertyName: String, propertyValue: Any): Iterator[Long]

  def searchRelationshipsByIndex(typeName: String, propertyName: String, propertyValue: Any): Iterator[StoredRelationshipWithProperty]

}
