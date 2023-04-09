package org.grapheco.pandadb.serializer

import io.netty.buffer.PooledByteBufAllocator

class IllegalKeyException(s: String) extends RuntimeException(s) {
}

object KeyConverter extends BaseSerializer {
  object KeyType extends Enumeration {
    type KeyType = Value

    val Node = Value(1)     // [keyType(1Byte),nodeId(8Bytes)] -> nodeValue(id, labels, properties)
    val NodeLabelIndex = Value(2)     // [keyType(1Byte),labelId(4Bytes),nodeId(8Bytes)] -> null
    val LabelPropertyMappingMeta = Value(3) // [keyType(1Byte),labelId(4Bytes),properties(x*4Bytes)] -> null
    val NodePropertyIndex = Value(4)  // // [keyType(1Bytes),indexId(4),propValue(xBytes),valueLength(xBytes),nodeId(8Bytes)] -> null

    val Relation = Value(5)  // [keyType(1Byte),relationId(8Bytes)] -> relationValue(id, fromNode, toNode, labelId, category)
    val RelationLabelIndex = Value(6) // [keyType(1Byte),labelId(4Bytes),relationId(8Bytes)] -> null
    val OutEdge = Value(7)  // [keyType(1Byte),fromNodeId(8Bytes),relationLabel(4Bytes),category(8Bytes),toNodeId(8Bytes)] -> relationValue(id,properties)
    val InEdge = Value(8)   // [keyType(1Byte),toNodeId(8Bytes),relationLabel(4Bytes),category(8Bytes),fromNodeId(8Bytes)] -> relationValue(id,properties)
    val NodePropertyIndexMeta = Value(9) // [keyType(1Byte),labelId(4Bytes),properties(x*4Bytes),name] -> indexDriver(String)

    val NodeLabel = Value(10) // [KeyType(1Byte), LabelId(4Byte)] --> LabelName(String)
    val RelationType = Value(11) // [KeyType(1Byte), LabelId(4Byte)] --> LabelName(String)
    val PropertyName = Value(12) // [KeyType(1Byte),PropertyId(4Byte)] --> propertyName(String)

    val NodeIdGenerator = Value(13)     // [keyType(1Byte)] -> MaxId(Long)
    val RelationIdGenerator = Value(14)     // [keyType(1Byte)] -> MaxId(Long)
    val IndexIdGenerator = Value(15)     // [keyType(1Byte)] -> MaxId(Long)
  }

  type NodeId     = Long
  type RelationId = Long
  type LabelId    = Int
  type TypeId     = Int
  type PropertyId = Int
  type IndexId    = Int
  type Value      = Array[Byte]

  val NODE_ID_SIZE     = 8
  val RELATION_ID_SIZE = 8
  val LABEL_ID_SIZE    = 4
  val TYPE_ID_SIZE     = 4
  val PROPERTY_ID_SIZE = 4
  val INDEX_ID_SIZE    = 4
  val IS_FULLTEXT_SIZE = 1

  val allocator: PooledByteBufAllocator = PooledByteBufAllocator.DEFAULT


  // [keyType(1Bytes),id(4Bytes)]
  def nodeLabelKeyToBytes(labelId: Int): Array[Byte] ={
    val _bytebuf = allocator.directBuffer()
    _bytebuf.writeByte(KeyType.NodeLabel.id.toByte)
    _bytebuf.writeInt(labelId)
    releaseBuf(_bytebuf)
  }

  // [keyType(1Bytes),id(4Bytes)]
  def relationTypeKeyToBytes(typeId: Int): Array[Byte] ={
    val _bytebuf = allocator.directBuffer()
    _bytebuf.writeByte(KeyType.RelationType.id.toByte)
    _bytebuf.writeInt(typeId)
    releaseBuf(_bytebuf)
  }

  // [keyType(1Bytes),id(4Bytes)]
  def propertyNameKeyToBytes(propertyNameId: Int): Array[Byte] ={
    val _bytebuf = allocator.directBuffer()
    _bytebuf.writeByte(KeyType.PropertyName.id.toByte)
    _bytebuf.writeInt(propertyNameId)
    releaseBuf(_bytebuf)
  }

  // [keyType(1Bytes)]
  def nodeIdGeneratorKeyToBytes(): Array[Byte] = {
    Array(KeyType.NodeIdGenerator.id.toByte)
  }
  // [keyType(1Bytes)]
  def relationIdGeneratorKeyToBytes(): Array[Byte] = {
    Array(KeyType.RelationIdGenerator.id.toByte)
  }
  // [KeyType(1Bytes)]
  def indexIdGeneratorKeyToBytes(): Array[Byte] = {
    Array(KeyType.IndexIdGenerator.id.toByte)
  }

}