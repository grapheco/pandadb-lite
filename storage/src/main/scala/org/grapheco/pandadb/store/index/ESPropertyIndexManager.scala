package org.grapheco.pandadb.store.index
import org.grapheco.pandadb.store.node.StoredNodeWithProperty
import org.grapheco.pandadb.store.relationship.StoredRelationshipWithProperty

import scala.concurrent.Future

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 13:28 2022/10/23
 * @Modified By:
 */
class ESPropertyIndexManager extends PropertyIndexManager {
  // pls: Connect to the es cluster and impl the following functions.

  override def buildIndex(label: String, propertyName: String): Future[Boolean] = ???

  override def buildIndex(labelId: Int, propertyName: Int): Future[Boolean] = ???

  override def hasIndex(label: String, propertyName: String): Boolean = ???

  override def dropIndex(label: String, propertyName: String): Future[Boolean] = ???

  override def searchNodeIdsByIndex(label: String, propertyName: String, propertyValue: Any): Iterator[Long] = ???

  override def searchNodesByIndex(label: String, propertyName: String, propertyValue: Any): Iterator[StoredNodeWithProperty] = ???

  override def searchRelationshipIdsByIndex(typeName: String, propertyName: String, propertyValue: Any): Iterator[Long] = ???

  override def searchRelationshipsByIndex(typeName: String, propertyName: String, propertyValue: Any): Iterator[StoredRelationshipWithProperty] = ???
}
