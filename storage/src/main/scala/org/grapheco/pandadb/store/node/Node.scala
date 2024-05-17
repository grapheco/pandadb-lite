package org.grapheco.pandadb.store.node

import org.grapheco.pandadb.serializer.{BaseSerializer, NodeSerializer}
import shapeless.Lazy

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 9:57 下午 2022/1/25
 * @Modified By:
 */

case class StoredNode(id: Long, labelIds: Array[Int], props: Map[Int, Array[Byte]]){
    val properties: Map[Int, Any] = props.mapValues(v=>{
      lazy val value: Any = BaseSerializer.decodeAny(v)
      value
    })
}

class StoredNodeWithProperty(override val id: Long,
                            override val labelIds: Array[Int],
                            override val props: Map[Int, Array[Byte]])
  extends StoredNode(id, labelIds, props){

  def mapsEqual(map1: Map[Int, Array[Byte]], map2: Map[Int, Array[Byte]]): Boolean = {
    if (map1.size != map2.size) return false
    map1.foreach { case (key, value) =>
      if (!map2.contains(key) || !value.sameElements(map2(key))) return false
    }
    true
  }

  override def equals(obj: Any): Boolean = {
    val other = obj.asInstanceOf[StoredNodeWithProperty]
    if (id == other.id && labelIds.sameElements(other.labelIds) && mapsEqual(props,other.props)) true
    else false
  }

  override def toString: String = s"<nodeId: $id, labels:[${labelIds.mkString(",")}], properties:{${properties.toList.mkString(",")}}>"
}

object StoredNodeWithProperty{
  def apply(id: Long, labelId: Array[Int], props: Map[Int, Array[Byte]]): StoredNodeWithProperty =
    new StoredNodeWithProperty(id, labelId, props)


  def asStoredNode(id: Long, labelId: Array[Int], props: Map[Int, Any]): StoredNodeWithProperty ={
    new StoredNodeWithProperty(id, labelId, props.mapValues(BaseSerializer.encodeAny(_)))
  }
}