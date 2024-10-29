package org.grapheco.pandadb.store.storage

import org.grapheco.pandadb.serializer.NodeSerializer
import org.grapheco.pandadb.store.transaction.{IsolationLevel, TransactionConfig, TransactionState}
import org.grapheco.pandadb.store.transaction.TransactionState.ROLLEDBACK
import org.rocksdb.{ColumnFamilyDescriptor, ColumnFamilyHandle, ColumnFamilyOptions, FlushOptions, ReadOptions, Transaction, TransactionDB, TransactionOptions, WriteBatch, WriteOptions}

import java.util.concurrent.ConcurrentHashMap

/**
 * @Author renhao
 * @Description:
 * @Data 2024/7/4 10:25
 * @Modified By:
 */
class RocksDBStorageTX(val rocksDB: TransactionDB, cfOptions:ColumnFamilyOptions, columnFamilyHandles:Seq[ColumnFamilyHandle]=Seq.empty) {

  private val defaultHandler = rocksDB.getDefaultColumnFamily
  private val userColumnFamilyHandles = columnFamilyHandles.filter(x=> !(x.getName.sameElements(defaultHandler.getName)))
  val readOptions = new ReadOptions()
  private val cfHandlers = new ConcurrentHashMap[Any, ColumnFamilyHandle]()
  userColumnFamilyHandles.foreach(handler=> cfHandlers.put(NodeSerializer.decodeShardKey2LabelId(handler.getName), handler))

  def getShards(): Array[Array[Byte]] = cfHandlers.values().toArray.map(_.asInstanceOf[ColumnFamilyHandle].getName)

  def beginTransaction(transactionConfig: TransactionConfig = TransactionConfig.builder().build()): KeyValueDBTransaction = {
    val readOptions = transactionConfig.readOptions
    val lazyTransaction = new LazyTransaction(rocksDB, readOptions, transactionConfig)
    lazy val tx: Transaction = lazyTransaction.initialized
    new KeyValueDBTransaction {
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

      override def close(): Unit = if(lazyTransaction.isInitialized) tx.close()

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

      override def deleteRange(key1: Array[Byte], key2: Array[Byte], shardKey: Array[Byte]): Unit = {
        assert(tx.isOwningHandle)
        val cfHandle = getCFHandler(shardKey)
        val iter = tx.getIterator(readOptions, cfHandle)
        iter.seek(key1)
        while (iter.isValid && java.util.Arrays.compare(iter.key(),key2)<0){
          tx.delete(cfHandle, iter.key())
          iter.next()
        }
      }

      override def newIterator(): KeyValueIterator = {
        assert(tx.isOwningHandle)
        val iter = tx.getIterator(readOptions, getCFHandler(null))

        new KeyValueIterator {
          override def isValid: Boolean = iter.isValid

          override def seek(key: Array[Byte]): Unit = iter.seek(key)

          override def seekToFirst(): Unit = iter.seekToFirst()

          override def seekToLast(): Unit = iter.seekToLast()

          override def seekForPrev(key: Array[Byte]): Unit = iter.seekForPrev(key)

          override def next(): Unit = iter.next()

          override def prev(): Unit = iter.prev()

          override def key(): Array[Byte] = iter.key()

          override def value(): Array[Byte] = iter.value()

          override def close(): Unit = iter.close()
        }
      }

      override def newIterator(shardKey: Array[Byte]): KeyValueIterator = {
        assert(tx.isOwningHandle)
        val iter = tx.getIterator(readOptions, getCFHandler(shardKey))
        new KeyValueIterator {
          override def isValid: Boolean = iter.isValid

          override def seek(key: Array[Byte]): Unit = iter.seek(key)

          override def seekToFirst(): Unit = iter.seekToFirst()

          override def seekToLast(): Unit = iter.seekToLast()

          override def seekForPrev(key: Array[Byte]): Unit = iter.seekForPrev(key)

          override def next(): Unit = iter.next()

          override def prev(): Unit = iter.prev()

          override def key(): Array[Byte] = iter.key()

          override def value(): Array[Byte] = iter.value()

          override def close(): Unit = iter.close()
        }
      }

      override def write(batch: Any): Unit = {
        assert(tx.isOwningHandle)
        tx.rebuildFromWriteBatch(batch.asInstanceOf[WriteBatch])
      }

      override def deleteByShard(shardKey: Array[Byte]): Unit = {
        assert(tx.isOwningHandle)
        val batch = new WriteBatch()
        val handle = getCFHandler(shardKey)
        val iter = tx.getIterator(readOptions, handle)
        iter.seekToFirst()
        while (iter.isValid){
          batch.delete(handle, iter.key())
          iter.next()
        }
        write(batch)
        rocksDB.compactRange(handle)
      }

      override def isOpen: Boolean = {
        tx.isOwningHandle
      }
    }
  }

  def getCFHandler(cf: Array[Byte]): ColumnFamilyHandle = {
    if(cf==null) return defaultHandler
    val cfValue = NodeSerializer.decodeShardKey2LabelId(cf)
//    if (!cfValue.isInstanceOf[Int] && !cfValue.isInstanceOf[String]) throw new Exception("The name of ColumnFamily must be of int or string type")
    val handle: ColumnFamilyHandle = cfHandlers.getOrDefault(cfValue, null)
    if (handle != null) handle else synchronized {
      val handle: ColumnFamilyHandle = cfHandlers.getOrDefault(cfValue, null)
      if(handle != null) handle else {
        val newHandler: ColumnFamilyHandle = rocksDB.createColumnFamily(new ColumnFamilyDescriptor(cf, cfOptions))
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
