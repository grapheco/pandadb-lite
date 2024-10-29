package org.grapheco.pandadb.serializer

import io.netty.buffer.PooledByteBufAllocator
import org.grapheco.pandadb.store.meta.TypeManager.{LabelId, NodeId, PropertyId}

import java.nio.ByteBuffer

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 10:25 下午 2022/1/25
 * @Modified By:
 */
object NodeSerializer extends AbstractNodeSerializer {
  val allocator: PooledByteBufAllocator = PooledByteBufAllocator.DEFAULT

  //The Buf should be cleared after each use, if not exported.
//  private val _bytebuf = allocator.directBuffer()
  override def encodeNodeKey(nodeId: NodeId, propId: PropertyId): Array[Byte] ={
    val _bytebuf = allocator.directBuffer()
    _bytebuf.writeLong(nodeId)
    _bytebuf.writeInt(propId)
    BaseSerializer.releaseBuf(_bytebuf)
  }

  override def decodeNodeKey(bytes: Array[Byte]): (NodeId, PropertyId) ={
    val _bytebuf = allocator.directBuffer()
    _bytebuf.writeBytes(bytes)
    val nodeId = _bytebuf.readLong()
    val propId = _bytebuf.readInt()
    _bytebuf.release()
    (nodeId, propId)
  }

//  def encodeShardKeyByLabel(labelId: Int): Array[Byte] = BaseSerializer.encodeAny(labelId)
//
//  def decodeShardKey2LabelId(byteArray: Array[Byte]): Int = BaseSerializer.decodeAny(byteArray).asInstanceOf[Int]

  def encodeShardKeyByLabel(labelId: Int): Array[Byte] ={
    val buffer = allocator.directBuffer()
    buffer.writeInt(labelId)
    BaseSerializer.releaseBuf(buffer)
  }

  def decodeShardKey2LabelId(byteArray: Array[Byte]): Int ={
    val _bytebuf = allocator.directBuffer()
    _bytebuf.writeBytes(byteArray)
    val labelID = _bytebuf.readInt()
    _bytebuf.release()
    labelID
  }

  //NodeLabelKey: [nodeId, labelId]
  def encodeNodeLabelKey(nodeId: NodeId, labelId: LabelId): Array[Byte] = {
    val _bytebuf = allocator.directBuffer()
    _bytebuf.writeLong(nodeId)
    _bytebuf.writeInt(labelId)
    BaseSerializer.releaseBuf(_bytebuf)
  }

  def encodeNodeLabelKey(nodeId: NodeId): Array[Byte] = {
    val _bytebuf = allocator.directBuffer()
    _bytebuf.writeLong(nodeId)
    // FIXME: [0000,00000001] --> [000000001,0000]
//    _bytebuf.writeInt(NONE_LABEL_ID)
    BaseSerializer.releaseBuf(_bytebuf)
  }

  def decodeNodeIdInNodeLabelKey(bytes: Array[Byte]): NodeId = {
    val _bytebuf = allocator.directBuffer()
    _bytebuf.writeBytes(bytes)
    val nodeId = _bytebuf.readLong()
    _bytebuf.release()
    nodeId
  }

  def decodeLabelIdInNodeLabelKey(bytes: Array[Byte]): LabelId = {
    val _bytebuf = allocator.directBuffer()
    _bytebuf.writeBytes(bytes)
    _bytebuf.readLong()
    val labelId: Int = try {
       _bytebuf.readInt()
    } catch {
      case ex: java.lang.IndexOutOfBoundsException =>  SpecialID.NONE_LABEL_ID
    }
    _bytebuf.release()
    labelId
  }

  def decodeNodeLabelIds(bytes: Array[Byte]): Array[Int] = {
    val _bytebuf = allocator.directBuffer()
    _bytebuf.writeBytes(bytes)
    val propType = SerializerDataType(_bytebuf.readByte().toInt)
    val labelIds: Array[Int] = BaseSerializer.decodeArray(_bytebuf, propType).asInstanceOf[Array[Int]]
    _bytebuf.release()
    labelIds
  }
}
