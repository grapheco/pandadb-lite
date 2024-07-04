package org.grapheco.pandadb.store.storage

import org.grapheco.pandadb.serializer.NodeSerializer
import org.grapheco.pandadb.store.transaction.{PandaIllegalStateException, TransactionState}
import org.grapheco.pandadb.store.transaction.TransactionState.ROLLEDBACK
import org.grapheco.pandadb.store.transaction.TransactionState.{COMMITTED, PREPARED, ROLLEDBACK}
import org.rocksdb.{ColumnFamilyDescriptor, ColumnFamilyHandle, FlushOptions, ReadOptions, Transaction, TransactionDB, WriteBatch, WriteOptions}

import java.util.concurrent.ConcurrentHashMap

/**
 * @Author renhao
 * @Description:
 * @Data 2024/7/4 10:25
 * @Modified By:
 */
class RocksDBStorageTX(val rocksDB: TransactionDB, columnFamilyHandles:Seq[ColumnFamilyHandle]=Seq.empty){

  private val defaultHandler = rocksDB.getDefaultColumnFamily
  private val cfHandlers = new ConcurrentHashMap[Int, ColumnFamilyHandle]()
  columnFamilyHandles.foreach(handler=> cfHandlers.put(NodeSerializer.decodeShardKey(handler.getName), handler))
  val readOptions = new ReadOptions()
  def getShards(): Array[Array[Byte]] = {
    cfHandlers.values.toArray.map(_.asInstanceOf[ColumnFamilyHandle].getName).toArray
      .filter(x=> !x.sameElements(Array(100,101,102,97,117,108,116))) //filter defaultHandler
  }

  def beginTransaction(): KeyValueDBTransaction = {
    val lazyTransaction = new LazyTransaction(rocksDB)
    lazy val tx: Transaction = lazyTransaction.initialized
    new KeyValueDBTransaction {
      //TODO check TransactionState before commit or rollback Otherwise
      override def commit(): Unit = {
        setState(TransactionState.PREPARED)
        if(getState==PREPARED) {
          if(lazyTransaction.isInitialized){
            tx.commit()
          }
          setState(TransactionState.COMMITTED)
        }
        else throw new PandaIllegalStateException("Transaction is not in prepared state.")
      }

      override def rollback(): Unit = {
        if(lazyTransaction.isInitialized){
          tx.rollback()
        }
        setState(ROLLEDBACK)
      }

      override def close(): Unit = if(lazyTransaction.isInitialized) tx.close()

      override def get(key: Array[Byte], shardKey: Array[Byte]): Array[Byte] = {
        tx.get(getCFHandler(shardKey), readOptions, key)
        //        tx.getForUpdate(readOptions,getCFHandler(shardKey),key,false)
      }

      override def put(key: Array[Byte], value: Array[Byte], shardKey: Array[Byte]): Unit = {
        tx.put(getCFHandler(shardKey), key, value)
      }

      override def delete(key: Array[Byte], shardKey: Array[Byte]): Unit = {
        tx.delete(getCFHandler(shardKey), key)
      }

      override def deleteRange(key1: Array[Byte], key2: Array[Byte], shardKey: Array[Byte]): Unit = {
        val cfHandle = getCFHandler(shardKey)
        val iter = tx.getIterator(readOptions, cfHandle)
        iter.seek(key1)
        while (iter.isValid && java.util.Arrays.compare(iter.key(),key2)<0){
          tx.delete(cfHandle, iter.key())
          iter.next()
        }
      }

      override def newIterator(): KeyValueIterator = {
        val iter = tx.getIterator(readOptions, getCFHandler(null))
        iter.seekToFirst()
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
        }
      }

      override def newIterator(shardKey: Array[Byte]): KeyValueIterator = {
        val iter = tx.getIterator(readOptions, getCFHandler(shardKey))
        iter.seekToFirst()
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
        }
      }

      override def write(batch: Any): Unit = tx.rebuildFromWriteBatch(batch.asInstanceOf[WriteBatch])

      override def deleteByShard(shardKey: Array[Byte]): Unit = {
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
    }
  }

  def getCFHandler(cf: Array[Byte]): ColumnFamilyHandle = {
    if(cf==null) return defaultHandler
    val cfLabel = NodeSerializer.decodeShardKey(cf)
    val handle: ColumnFamilyHandle = cfHandlers.getOrDefault(cfLabel, null)
    if (handle != null) handle else synchronized {
      val handle: ColumnFamilyHandle = cfHandlers.getOrDefault(cfLabel, null)
      if(handle != null) handle else {
        val newHandler: ColumnFamilyHandle = rocksDB.createColumnFamily(new ColumnFamilyDescriptor(cf))
        cfHandlers.put(cfLabel, newHandler)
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
    cfHandlers.remove(NodeSerializer.decodeShardKey(shardKey))
    getCFHandler(shardKey)
  }

  def flush(): Unit = rocksDB.flush(new FlushOptions)

  def close(): Unit = {
    cfHandlers.values.toArray.foreach(_.asInstanceOf[ColumnFamilyHandle].close())
    defaultHandler.close()
    rocksDB.close()
  }
}
class LazyTransaction(val rocksDB: TransactionDB){
  private var _initialized = false
  private lazy val _value = {
    _initialized = true
    val writeOptions: WriteOptions = new WriteOptions()
    rocksDB.beginTransaction(writeOptions)
  }
  def initialized: Transaction = _value
  def isInitialized: Boolean = _initialized
}
