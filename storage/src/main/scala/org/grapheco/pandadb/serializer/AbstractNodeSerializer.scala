package org.grapheco.pandadb.serializer

import org.grapheco.pandadb.store.meta.TypeManager.{LabelId, NodeId, PropertyId}

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 4:33 下午 2022/1/23
 * @Modified By:
 */
trait AbstractNodeSerializer extends BaseSerializer {

  def encodeNodeKey(id: Long, propId: PropertyId): Array[Byte]

  def decodeNodeKey(bytes: Array[Byte]): (NodeId, PropertyId)
}
