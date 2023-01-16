package org.grapheco.pandadb.serializer

import io.netty.buffer.{ByteBuf, PooledByteBufAllocator}
import org.grapheco.pandadb.store.meta.TypeManager.{KeyType, LabelId, PropertyId}

/**
 * @Author: tianyao
 * @Description: SBLOBMetaDataSerializer
 * @Date: Created at 10:31 上午 2023/01/13
 * @Modified By:
 */
object SBlobMetaDataSerializer extends BaseSerializer {
  private val allocator: PooledByteBufAllocator = PooledByteBufAllocator.DEFAULT

  def encodeSBLOBMetaData(metaData: Map[String, (Long,Int)]): Array[Byte] = {
    val _bytebuf = allocator.directBuffer()
    _encodeSBLOBMetaData(metaData, _bytebuf)
    val metaDataBytes: Array[Byte] = BaseSerializer.releaseBuf(_bytebuf)
    val metaDataLenBytes: Array[Byte] = BaseSerializer.encodeInt(metaDataBytes.length)
    metaDataLenBytes++metaDataBytes
  }

  def decodeSBLOBMetaData(bytes:Array[Byte]):Map[String,(Long,Int)] = {
    val _bytebuf = allocator.directBuffer()
    _bytebuf.writeBytes(bytes)
    val metaData: Map[String, (Long,Int)] = _decodeSBLOBMetaData(_bytebuf)
    _bytebuf.release()
    metaData
  }

  protected def _encodeSBLOBMetaData(metaData: Map[String, (Long,Int)], byteBuf: ByteBuf): Unit = {
    val propNum: Int = metaData.size
    byteBuf.writeInt(propNum)
    metaData.foreach(kv => _writeSBLOBMetaDataKV(kv._1, kv._2, byteBuf))
  }

  protected def _writeSBLOBMetaDataKV(key: String, value: (Long,Int), byteBuf: ByteBuf): Unit = {
    _encodeString(key, byteBuf)
    BaseSerializer.encodeLong(value._1)
    BaseSerializer.encodeInt(value._2)
  }

  protected def _decodeSBLOBMetaData(byteBuf: ByteBuf): Map[String, (Long,Int)] = {
    val mapNum: Int = byteBuf.readInt()
    val metaData: Map[String, (Long,Int)] = new Array[Int](mapNum).map(item => {
      val key: String = _decodeStringWithFlag(byteBuf)
      val innerBlobOffset:Long = byteBuf.readLong()
      val innerBlobLength:Int = byteBuf.readInt()
      key -> (innerBlobOffset,innerBlobLength)
    }).toMap
    metaData
  }

}
