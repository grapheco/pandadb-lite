package org.grapheco.pandadb.store.relationship

import org.grapheco.pandadb.serializer.RelationshipSerializer

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 7:24 上午 2022/1/26
 * @Modified By:
 */
case class StoredRelationship(id: Long, from: Long, to: Long, typeId: Int, sourceBytes: Array[Byte] = Array.emptyByteArray) {
  lazy val properties:Map[Int,Any] = Map.empty
}

class StoredRelationshipWithProperty(override val id: Long,
                                     override val from: Long,
                                     override val to: Long,
                                     override val typeId: Int,
                                     override val sourceBytes: Array[Byte])
  extends StoredRelationship(id, from, to, typeId, sourceBytes) {

  def this(id: Long, from: Long, to: Long, typeId: Int, props: Map[Int, Any]) = {
    this(id, from, to, typeId, RelationshipSerializer.encodeRelationship(id, from, to, typeId, props))
  }

  override lazy val properties: Map[Int, Any] = RelationshipSerializer.decodePropertiesFromFullRelationship(sourceBytes)
  def invert() = new StoredRelationshipWithProperty(id, to, from, typeId, sourceBytes)

  override def toString: String = s"<relationId: $id, relationType:$typeId, properties:{${properties.toList.mkString(",")}}>"
}