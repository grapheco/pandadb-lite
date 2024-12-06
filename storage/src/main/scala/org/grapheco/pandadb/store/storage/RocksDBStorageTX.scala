package org.grapheco.pandadb.store.storage

import org.grapheco.pandadb.serializer.{BaseSerializer, NodeSerializer}
import org.grapheco.pandadb.store.transaction.{IsolationLevel, TransactionConfig, TransactionState}
import org.grapheco.pandadb.store.transaction.TransactionState.ROLLEDBACK
import org.rocksdb.{ColumnFamilyDescriptor, ColumnFamilyHandle, ColumnFamilyOptions, FlushOptions, ReadOptions, RocksIterator, Transaction, TransactionDB, TransactionLogIterator, TransactionOptions, WriteBatch, WriteOptions}

import java.util.concurrent.ConcurrentHashMap
import scala.collection.mutable.ListBuffer

/**
 * @Author renhao
 * @Description:
 * @Data 2024/7/4 10:25
 * @Modified By:
 */
class RocksDBStorageTX(val rocksDB: TransactionDB, cfOptions:ColumnFamilyOptions, columnFamilyHandles:Seq[ColumnFamilyHandle]=Seq.empty) {

  private val defaultHandler = rocksDB.getDefaultColumnFamily
  private val userColumnFamilyHandles = columnFamilyHandles.filter(x=> !(x.getName.sameElements(defaultHandler.getName)))
  private val cfHandlers = new ConcurrentHashMap[Any, ColumnFamilyHandle]()
  userColumnFamilyHandles.foreach(handler=> cfHandlers.put(decodeShardKey(handler.getName), handler))

  def getShards(): Array[Array[Byte]] = cfHandlers.values().toArray.map(_.asInstanceOf[ColumnFamilyHandle].getName)

  private var currentSeqNumber: Long = 1L
  def setCurrentSeqNumber(seqNum: Long): Unit = currentSeqNumber = seqNum
  def getCurrentSeqNumber(): Long = currentSeqNumber
  def getLatestSequenceNumber = rocksDB.getLatestSequenceNumber
  def getWalIter(seqNumber: Long = currentSeqNumber): TransactionLogIterator = rocksDB.getUpdatesSince(seqNumber)

  def beginTransaction(transactionConfig: TransactionConfig = TransactionConfig.builder().build()): KeyValueDBTransaction = {
    val readOptions = transactionConfig.readOptions
    val lazyTransaction = new LazyTransaction(rocksDB, readOptions, transactionConfig)
    lazy val tx: Transaction = lazyTransaction.initialized
    new KeyValueDBTransaction {
      val listIterator = new ListBuffer[RocksIterator]
      //TODO check TransactionState before commit or rollback Otherwise
      override def commit(): Unit = {
        if(lazyTransaction.isInitialized){
            tx.commit()
          setState(TransactionState.COMMITTED)
        }
      }

      override def rollback(): Unit = {
        if(lazyTransaction.isInitialized){
          tx.rollback()
        }
        setState(ROLLEDBACK)
      }

      override def close(): Unit = {
        if(lazyTransaction.isInitialized) {
          listIterator.foreach(_.close())
          tx.close()
        }
      }

      override def get(key: Array[Byte], shardKey: Array[Byte]): Array[Byte] = {
        assert(tx.isOwningHandle)
        tx.get(readOptions, getCFHandler(shardKey), key)
      }

      override def put(key: Array[Byte], value: Array[Byte], shardKey: Array[Byte]): Unit = {
        assert(tx.isOwningHandle)
        tx.put(getCFHandler(shardKey), key, value)
      }

      override def delete(key: Array[Byte], shardKey: Array[Byte]): Unit = {
        assert(tx.isOwningHandle)
        tx.delete(getCFHandler(shardKey), key)
      }

      override def deleteRange(startKey: Array[Byte], endKey: Array[Byte], shardKey: Array[Byte]): Unit = {
        assert(tx.isOwningHandle)
        val cfHandle = getCFHandler(shardKey)
        val iter = tx.getIterator(readOptions, cfHandle)
        iter.seek(startKey)
        while (iter.isValid && java.util.Arrays.compare(iter.key(),endKey)<0){
          tx.delete(cfHandle, iter.key())
          iter.next()
        }
      }

      override def newIterator(shardKey: Array[Byte], iskeepAlive: Boolean): KeyValueIterator = {
        assert(tx.isOwningHandle)
        val iter = tx.getIterator(readOptions, getCFHandler(shardKey))
        if(iskeepAlive) listIterator.append(iter)
        new KeyValueIterator {
          override def isValid: Boolean = if(iter.isOwningHandle) iter.isValid else false

          override def seek(key: Array[Byte]): Unit = if(iter.isOwningHandle) iter.seek(key)

          override def seekToFirst(): Unit = if(iter.isOwningHandle) iter.seekToFirst()

          override def seekToLast(): Unit =  if(iter.isOwningHandle) iter.seekToLast()

          override def seekForPrev(key: Array[Byte]): Unit = if(iter.isOwningHandle) iter.seekForPrev(key)

          override def next(): Unit = if(iter.isOwningHandle) iter.next()

          override def prev(): Unit = if(iter.isOwningHandle) iter.prev()

          override def key(): Array[Byte] = if(iter.isOwningHandle) iter.key() else null

          override def value(): Array[Byte] = if(iter.isOwningHandle) iter.value() else null

          override def close(): Unit = if(iter.isOwningHandle) iter.close()
        }
      }

      override def write(batch: Any): Unit = {
        assert(tx.isOwningHandle)
        tx.rebuildFromWriteBatch(batch.asInstanceOf[WriteBatch])
      }

      override def deleteByShard(shardKey: Array[Byte]): Unit = {
        assert(tx.isOwningHandle)
        var index = 0
        val batch = new WriteBatch()
        val handle = getCFHandler(shardKey)
        val iter = tx.getIterator(readOptions, handle)
        iter.seekToFirst()
        while (iter.isValid){
          batch.delete(handle, iter.key())
          index += 1
          iter.next()
          if(index == 800){ //TODO batch Size can be configured
            write(batch)
            batch.clear()
            index = 0
          }
        }
        if(index > 0) write(batch)
        batch.close()
        rocksDB.compactRange(handle)
      }

      override def isOpen: Boolean = {
        tx.isOwningHandle
      }
    }
  }

  private def decodeShardKey(cfName: Array[Byte]): Any = {
    if (cfName.length == 4) return NodeSerializer.decodeShardKey2LabelId(cfName)
    val cfValue = BaseSerializer.decodeAny(cfName)
    if (!cfValue.isInstanceOf[String]) throw new Exception("The name of ColumnFamily must be of int or string type")
    cfValue
  }

  def getCFHandler(cfName: Array[Byte]): ColumnFamilyHandle = {
    if(cfName==null) return defaultHandler
    val cfValue = decodeShardKey(cfName)
    val handle: ColumnFamilyHandle = cfHandlers.getOrDefault(cfValue, null)
    if (handle != null) handle else synchronized {
      val handle: ColumnFamilyHandle = cfHandlers.getOrDefault(cfValue, null)
      if(handle != null) handle else {
        val newHandler: ColumnFamilyHandle = rocksDB.createColumnFamily(new ColumnFamilyDescriptor(cfName, cfOptions))
        cfHandlers.put(cfValue, newHandler)
        newHandler
      }
    }
  }

  def compactRange(start:Array[Byte], end:Array[Byte], shardKey: Array[Byte]=null): Unit ={
    rocksDB.compactRange(getCFHandler(shardKey), start, end)
  }

  def write(option: Any, batch: Any): Unit = rocksDB.write(option.asInstanceOf[WriteOptions], batch.asInstanceOf[WriteBatch])

  def deleteShard(shardKey: Array[Byte]): Unit = {
    val handler = getCFHandler(shardKey)
    rocksDB.dropColumnFamily(handler )
    rocksDB.destroyColumnFamilyHandle(handler)
    cfHandlers.remove(NodeSerializer.decodeShardKey2LabelId(shardKey))
    getCFHandler(shardKey)
  }

  def flush(): Unit = rocksDB.flush(new FlushOptions)

  def close(): Unit = {
    cfHandlers.values.toArray.foreach(_.asInstanceOf[ColumnFamilyHandle].close())
    defaultHandler.close()
    rocksDB.close()
  }
}


class LazyTransaction(rocksDB: TransactionDB, readOptions: ReadOptions, transactionConfig: TransactionConfig){
  private var _initialized = false
  var tx: Transaction = _
  def initialized: Transaction = synchronized {
    if(_initialized == true) tx
    else{
      _initialized = true
      val txnOptions = new TransactionOptions()
        .setExpiration(transactionConfig.lockTimeout)
        .setLockTimeout(transactionConfig.lockTimeout)
      val writeOptions: WriteOptions = transactionConfig.writeOption
      tx = rocksDB.beginTransaction(writeOptions, txnOptions)
      transactionConfig.isolationLevel match {
        case IsolationLevel.RepeatableRead =>
          tx.setSnapshot()
          readOptions.setSnapshot(tx.getSnapshot)
        case _ =>
      }
    }
    tx
  }
  def isInitialized: Boolean = _initialized
}
