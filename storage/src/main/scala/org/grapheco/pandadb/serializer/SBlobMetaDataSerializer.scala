package org.grapheco.pandadb.serializer

import io.netty.buffer.PooledByteBufAllocator
import org.grapheco.pandadb.store.meta.TypeManager.{KeyType, LabelId, PropertyId}

/**
 * @Author: echeco
 * @Description: SBLOBMetaDataSerializer
 * @Date: Created at 10:31 上午 2023/01/13
 * @Modified By:
 */
object SBlobMetaDataSerializer{
  private val allocator: PooledByteBufAllocator = PooledByteBufAllocator.DEFAULT

  def encodeSBLOBMetaData(metaData: Map[String, Array[Int]]): Array[Byte] = {
    val _bytebuf = allocator.directBuffer()
    BaseSerializer.encodeSBLOBMetaData(metaData, _bytebuf)
    val dataBytes: Array[Byte] = BaseSerializer.releaseBuf(_bytebuf)
    val dataLenBytes = BaseSerializer.encodeInt(dataBytes.length)
    dataLenBytes++dataBytes
  }

  def decodeSBLOBMetaData(bytes:Array[Byte]):Map[String,Array[Int]] = {
    val _bytebuf = allocator.directBuffer()
    _bytebuf.writeBytes(bytes)
    val metaData: Map[String, Array[Int]] = BaseSerializer.decodeSBLOBMetaData(_bytebuf)
    _bytebuf.release()
    metaData
  }

}
