package org.grapheco.pandadb.store.relationship

import org.grapheco.pandadb.store.meta.TypeManager.TypeId

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 9:28 下午 2022/2/2
 * @Modified By:
 */
trait RelationStoreSPI {

  def allRelationTypes(): Array[String];

  def allRelationTypeIds(): Array[Int];

  def relationCount: Long

  def getRelationTypeName(relationTypeId: Int): Option[String];

  def getRelationTypeId(relationTypeName: String): Option[Int];

  def addRelationType(relationTypeName: String): Int;

  def allPropertyKeys(): Array[String];

  def allPropertyKeyIds(): Array[Int];

  def getPropertyKeyName(keyId: Int): Option[String];

  def getPropertyKeyId(keyName: String): Option[Int];

  def addPropertyKey(keyName: String): Int;

  def relSetType(relId: Long, relationTypeId: Int): Unit

  def relRemoveType(relId: Long, relationTypeId: Int): Unit

  def getRelationTypeIdByID(relId: Long): Option[Int]

  def getRelationTypeNameById(relId: Long): Option[String]

  def getRelationById(relId: Long): Option[StoredRelationship];

  def getRelationIdsByRelationType(relationTypeId: Int): Iterator[Long];

  def getRelationsByRelationType(relationTypeId: Int): Iterator[StoredRelationship]

  def relationSetProperty(relationId: Long, propertyKeyId: Int, propertyValue: Any): Unit;

  def relationRemoveProperty(relationId: Long, propertyKeyId: Int): Any;

  def relationRemoveAllProperties(relationId: Long): Any;

  def deleteRelation(relationId: Long): Unit;

  def deleteRelations(relationIds: scala.collection.Seq[Long]): Unit

  def deleteRelationType(relationIds: scala.collection.Seq[Long]): Unit

  def deleteRelationByTypeId(typeId: TypeId): Unit

  def findToNodeIds(fromNodeId: Long): Iterator[Long];

  def findToNodeIds(fromNodeId: Long, relationType: Int): Iterator[Long];

  def findFromNodeIds(toNodeId: Long): Iterator[Long];

  def findFromNodeIds(toNodeId: Long, relationType: Int): Iterator[Long];

  def newRelationId(): Long;

  def addRelation(relation: StoredRelationship): Unit

  def addRelation(relationshipId: Long, fromId: Long, toId: Long, typeId: Int, props: Map[Int, Any])

  def allRelations(withProperty: Boolean = false): Iterator[StoredRelationship]

  def findOutRelations(fromNodeId: scala.collection.Seq[Long]): Iterator[StoredRelationship]

  def findInRelations(toNodeId: scala.collection.Seq[Long]): Iterator[StoredRelationship]

  def findOutRelationsWithType(keys: (Long, Int)*): Iterator[StoredRelationship]

  def findInRelationsWithType(keys: (Long, Int)*): Iterator[StoredRelationship]

  def findOutRelations(fromNodeId: Long): Iterator[StoredRelationship] = findOutRelations(fromNodeId, None)

  def findOutRelations(fromNodeId: Long, edgeType: Option[Int] = None): Iterator[StoredRelationship]

  def findInRelations(toNodeId: Long): Iterator[StoredRelationship] = findInRelations(toNodeId, None)

  def findInRelations(toNodeId: Long, edgeType: Option[Int] = None): Iterator[StoredRelationship]

  def findInRelationsBetween(toNodeId: Long, fromNodeId: Long, edgeType: Option[Int] = None): Iterator[StoredRelationship]

  def findOutRelationsBetween(fromNodeId: Long, toNodeId: Long, edgeType: Option[Int] = None): Iterator[StoredRelationship]

  def close(): Unit
}
