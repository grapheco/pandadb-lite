package org.grapheco.pandadb.serializer

import io.netty.buffer.PooledByteBufAllocator
import org.grapheco.pandadb.store.meta.TypeManager.{KeyType, LabelId, PropertyId}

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

  def encodeNodePropertyIndexMetaKey(labelId: LabelId, propertyIds: Array[PropertyId]): Array[Byte] = {
    val _bytebuf = _allocator.directBuffer()
    _bytebuf.writeByte(KeyType.NodePropertyIndexMeta.id.toByte)
    _bytebuf.writeInt(labelId)
    BaseSerializer.encodeArray(propertyIds.sorted, _bytebuf)
    BaseSerializer.releaseBuf(_bytebuf)
  }


  def encodeNodePropertyIndexMetaValue(name: String, status: Int, driver: String): Array[Byte] = {
    val _bytebuf = _allocator.directBuffer()
    BaseSerializer.encodeString(name, _bytebuf)
    _bytebuf.writeInt(status)
    BaseSerializer.encodeString(driver, _bytebuf)
    BaseSerializer.releaseBuf(_bytebuf)
  }

  def decodeNodePropertyIndexMetaKey(bytes: Array[Byte]): (LabelId, Array[PropertyId]) = {
    val _bytebuf = _allocator.directBuffer()
    _bytebuf.writeBytes(bytes)
    _bytebuf.readByte()
    val lableId = _bytebuf.readInt()
    val propType = SerializerDataType(_bytebuf.readByte().toInt)
    val propertyIds: Array[Int] = BaseSerializer.decodeArray(_bytebuf, propType).asInstanceOf[Array[Int]]
    _bytebuf.release()
    (lableId, propertyIds)
  }

  def decodeNodePropertyIndexMetaValue(bytes: Array[Byte]): (String, Int, String) = {
    val _bytebuf = _allocator.directBuffer()
    _bytebuf.writeBytes(bytes)
    val name = BaseSerializer.decodeStringWithFlag(_bytebuf)
    val status = _bytebuf.readInt()
    val driver = BaseSerializer.decodeStringWithFlag(_bytebuf)
    _bytebuf.release()
    (name, status, driver)
  }

  def decodeCurrentId(bytes: Array[Byte]): Long = {
    val _bytebuf = _allocator.directBuffer()
    _bytebuf.writeBytes(bytes)
    val currentId: Long = _bytebuf.readLong()
    _bytebuf.clear()
    currentId
  }

}
