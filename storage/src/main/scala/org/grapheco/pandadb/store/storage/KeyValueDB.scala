package org.grapheco.pandadb.store.storage

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 5:44 下午 2022/1/28
 * @Modified By:
 */
trait KeyValueDB {
  def get(key: Array[Byte], shardKey: Array[Byte]=null): Array[Byte]
  def getCFHandler(shardKey: Array[Byte]): Any
  def getShards(): Array[Array[Byte]]
  def compactRange(start:Array[Byte], end:Array[Byte], shardKey: Array[Byte]=null)
  def put(key: Array[Byte], value: Array[Byte], shardKey: Array[Byte]=null):Unit
  def write(option: Any, batch: Any):Unit // TODO option and batch trait
  def deleteShard(shardKey: Array[Byte])
  def delete(key: Array[Byte], shardKey: Array[Byte]=null):Unit
  def deleteRange(key1: Array[Byte], key2: Array[Byte], shardKey: Array[Byte]=null)
  def newIterator():KeyValueIterator
  def newIterator(shardKey: Array[Byte]):KeyValueIterator
  def flush():Unit
  def close():Unit
}

trait KeyValueIterator {
  def isValid: Boolean
  def seek(key: Array[Byte]): Unit
  def seekToFirst():Unit
  def seekToLast():Unit
  def seekForPrev(key: Array[Byte]):Unit
  def next():Unit
  def prev():Unit
  def key():Array[Byte]
  def value():Array[Byte]
}

trait KeyValueWriteBatch {
  def put(key: Array[Byte], value: Array[Byte]):Unit
}
