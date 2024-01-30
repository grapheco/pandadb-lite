package org.grapheco.pandadb.store.node

import org.grapheco.pandadb.serializer.{BaseSerializer, NodeSerializer}
import org.grapheco.pandadb.store.storage.RocksDBStorage
import org.grapheco.pandadb.store.storage.KeyValueDB
import io.netty.buffer.{ByteBuf, PooledByteBufAllocator}

/**
 * @Author: RenHao
 * @Description:
 * @Date: Created at 12/12/23 3:29 PM
 * @Modified By:
 */
class NodeIdMapStore(path:String) {
  val arrayDB = Array(RocksDBStorage.getDB(path+"db0"),RocksDBStorage.getDB(path+"db1")
    ,RocksDBStorage.getDB(path+"db2"),RocksDBStorage.getDB(path+"db3") )
  val allocator: PooledByteBufAllocator = PooledByteBufAllocator.DEFAULT
  def encodeKey(labelId: Int, labelNodeId:Long):Array[Byte] = {
    val _bytebuf = allocator.directBuffer()
    _bytebuf.writeInt(labelId)
    _bytebuf.writeLong(labelNodeId)
    BaseSerializer.releaseBuf(_bytebuf)
  }
  def decodeNodeKey(bytes: Array[Byte]): (Int, Long) = {
    val _bytebuf = allocator.directBuffer()
    _bytebuf.writeBytes(bytes)
    val labelId = _bytebuf.readInt()
    val LabelNodeId = _bytebuf.readLong()
    _bytebuf.release()
    ( labelId, LabelNodeId)
  }
  def encodeValue(nodeId: Long):Array[Byte] = {
    val _bytebuf = allocator.directBuffer()
    _bytebuf.writeLong(nodeId)
    BaseSerializer.releaseBuf(_bytebuf)
  }
  def decodeValue(bytes: Array[Byte]): Long = {
    val _bytebuf = allocator.directBuffer()
    _bytebuf.writeBytes(bytes)
    val long = _bytebuf.readLong()
    _bytebuf.release()
    long
  }

  def set(labelId: Int, labelNodeId:Long, nodeId: Long): Unit = {
    val index = (Math.abs(labelNodeId)%4).toInt
    arrayDB(index).put(encodeKey(labelId, labelNodeId), encodeValue(nodeId))
  }

  def get(labelId: Int, labelNodeId:Long): Array[Byte] = {
    val index = (Math.abs(labelNodeId)%4).toInt
    arrayDB(index).get(encodeKey(labelId, labelNodeId))
  }

  def getAll(labelId: Int, index:Int): Iterator[(Int,Long,Long)] = {
    val keyPrefix = BaseSerializer.encodeInt(labelId)
    val iter = arrayDB(index).newIterator()
    iter.seek(keyPrefix)
    new Iterator[(Int,Long,Long)]() {
      override def hasNext: Boolean = iter.isValid && iter.key().startsWith(keyPrefix)

      override def next(): (Int,Long,Long) = {
        val key = decodeNodeKey(iter.key())
        val value = BaseSerializer.decodeLong(iter.value())
        iter.next()
        (key._1,key._2,value)
      }
    }
  }

  def close(): Unit ={
    arrayDB.foreach(_.close())
  }

}
