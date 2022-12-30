package org.grapheco.pandadb.serializer

import io.netty.buffer.PooledByteBufAllocator
import org.grapheco.pandadb.store.meta.TypeManager.{LabelId, PropertyId, KeyType}

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 6:46 下午 2022/2/1
 * @Modified By:
 */
object MetaDataSerializer extends BaseSerializer {
  private val _allocator: PooledByteBufAllocator = PooledByteBufAllocator.DEFAULT

  def decodeNameIdFromMetaKey(bytes: Array[Byte]): Int = {
    val _bytebuf = _allocator.directBuffer()
    _bytebuf.writeBytes(bytes)
    _bytebuf.readByte()
    val nameId: Int = _bytebuf.readInt()
    _bytebuf.clear()
    _bytebuf.release()
    nameId
  }

  def encodePropertyIdKey(propertyId: PropertyId): Array[Byte] = {
    val _bytebuf = _allocator.directBuffer()
    _bytebuf.writeByte(KeyType.PropertyName.id.toByte)
    _bytebuf.writeInt(propertyId)
    BaseSerializer.releaseBuf(_bytebuf)
  }

  def encodeNodeLabelKey(labelId: LabelId): Array[Byte] = {
    val _bytebuf = _allocator.directBuffer()
    _bytebuf.writeByte(KeyType.NodeLabel.id.toByte)
    _bytebuf.writeInt(labelId)
    BaseSerializer.releaseBuf(_bytebuf)
  }

  def decodeCurrentId(bytes: Array[Byte]): Long = {
    val _bytebuf = _allocator.directBuffer()
    _bytebuf.writeBytes(bytes)
    val currentId: Long = _bytebuf.readLong()
    _bytebuf.clear()
    _bytebuf.release()
    currentId
  }

}
