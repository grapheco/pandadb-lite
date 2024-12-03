package org.grapheco.pandadb.store.storage

import org.grapheco.pandadb.store.transaction.TransactionState.{STARTED, TransactionState}

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 5:44 下午 2022/1/28
 * @Modified By:
 */

trait KeyValueDB {
  def get(key: Array[Byte], shardKey: Array[Byte]=null): Array[Byte]
  def put(key: Array[Byte], value: Array[Byte], shardKey: Array[Byte]=null):Unit
  def delete(key: Array[Byte], shardKey: Array[Byte]=null):Unit
  def deleteRange(key1: Array[Byte], key2: Array[Byte], shardKey: Array[Byte]=null)
  def newIterator(shardKey: Array[Byte]=null):KeyValueIterator
  def close():Unit
}

trait KeyValueDBTransaction{
  private var state: TransactionState = STARTED

  def get(key: Array[Byte], shardKey: Array[Byte]=null): Array[Byte]
  def put(key: Array[Byte], value: Array[Byte], shardKey: Array[Byte]=null):Unit
  def delete(key: Array[Byte], shardKey: Array[Byte]=null):Unit
  def deleteRange(startKey: Array[Byte], endKey: Array[Byte], shardKey: Array[Byte]=null)
  def newIterator(shardKey: Array[Byte] = null, keepAlive: Boolean = false):KeyValueIterator

  def isOpen: Boolean
  def getState: TransactionState = state
  def setState(newState: TransactionState): Unit = state=newState
  def commit(): Unit
  def rollback(): Unit
  def close(): Unit
  def write(batch: Any): Unit
  def deleteByShard(shardKey: Array[Byte]): Unit
}

trait KeyValueIterator extends AutoCloseable{
  def isValid: Boolean
  def seek(key: Array[Byte]): Unit
  def seekToFirst():Unit
  def seekToLast():Unit
  def seekForPrev(key: Array[Byte]):Unit
  def next():Unit
  def prev():Unit
  def key():Array[Byte]
  def value():Array[Byte]
  def close(): Unit
}

trait KeyValueWriteBatch {
  def put(key: Array[Byte], value: Array[Byte]):Unit
}
