package org.grapheco.pandadb.store.relationship

import org.grapheco.pandadb.serializer.{BaseSerializer, RelationshipSerializer}

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 7:24 上午 2022/1/26
 * @Modified By:
 */

case class StoredRelationship(id: Long, from: Long, to: Long, typeId: Int, props: Map[Int, Array[Byte]] = Map.empty) {
  lazy val properties: Map[Int, Any] = props.mapValues(v => {
    lazy val value: Any = BaseSerializer.decodeAny(v)
    value
  })
  def invert() = StoredRelationship(id, to, from, typeId, props)
  override def toString: String = s"<relationId: $id, fromId: $from, toId: $to, relationType:$typeId, properties:{${properties.toList.mkString(",")}}>"
}

object StoredRelationship{
  def createStoredRelationship(id: Long, from: Long, to: Long, typeId: Int, props: Map[Int, Any]): StoredRelationship ={
    StoredRelationship(id, from, to, typeId, props.mapValues(BaseSerializer.encodeAny(_)))
  }
}