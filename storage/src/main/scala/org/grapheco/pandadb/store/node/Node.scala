package org.grapheco.pandadb.store.node

import org.grapheco.pandadb.serializer.NodeSerializer

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 9:57 下午 2022/1/25
 * @Modified By:
 */

case class StoredNode(id: Long, labelIds: Array[Int], sourceBytes: Array[Byte]) {
  lazy val properties:Map[Int,Any] = Map.empty
}

// Warning: DO NOT use properties in any func in the Node, or it would be instant.
class StoredNodeWithProperty(override val id: Long,
                             override val labelIds: Array[Int],
                             override val sourceBytes: Array[Byte])
  extends StoredNode(id, labelIds, sourceBytes){

  def this(id: Long, labelId: Array[Int], props: Map[Int, Any]) = {
    this(id, labelId, NodeSerializer.encodeNodeWithProperties(id, labelId, props))
  }

  override lazy val properties: Map[Int, Any] = NodeSerializer.decodePropertiesFromFullNode(sourceBytes)

  override def equals(obj: Any): Boolean = {
    val other = obj.asInstanceOf[StoredNodeWithProperty]
    if (id == other.id && labelIds.sameElements(other.labelIds) && properties.sameElements(other.properties)) true
    else false
  }

  override def toString: String = s"<nodeId: $id, labels:[${labelIds.mkString(",")}], properties:{${properties.toList.mkString(",")}}>"
}

