package org.grapheco.pandadb.store.index

import org.grapheco.pandadb.serializer.MetaDataSerializer
import org.grapheco.pandadb.store.storage.{KeyValueDBTransaction, RocksDBStorageTX}
import org.grapheco.pandadb.store.meta.IdGenerator
import org.grapheco.pandadb.store.transaction.{InternalTransaction, InternalTransactionalStore, TransactionConfig}
import org.grapheco.pandadb.util.{LoanPattern, Logging}

import scala.collection.mutable

class IndexMetaStore(rocksDB: RocksDBStorageTX) extends InternalTransactionalStore {

  override def beginTransaction(transactionConfig: TransactionConfig): IndexMetaStoreTransaction = {
    val indexMetaTX = rocksDB.beginTransaction(transactionConfig)
    IndexMetaStoreTransaction(indexMetaTX, new IndexMetaStoreAPI(indexMetaTX), new IdGenerator(indexMetaTX, 200) )
  }

  override def close(): Unit = rocksDB.close()
}

case class IndexMetaStoreTransaction(db: KeyValueDBTransaction, indexMetaStoreAPI: IndexMetaStoreAPI, idGenerator: IdGenerator)
extends InternalTransaction {

  override def close(): Unit = db.close()

  override def commit(): Unit = db.commit()

  override def rollback(): Unit = db.rollback()
}

class IndexMetaStoreAPI(db: KeyValueDBTransaction)  extends Logging {

  /**
   * Index MetaData
   *
   * ╔═════════════════════════╦═══════════════════╗
   * ║              key        ║     value         ║
   * ╠═════════╦═══════╦═══════╬══════════╦════════╣
   * ║ indexId ║ label ║ props ║  status  ║ driver ║
   * ╚═════════╩═══════╩═══════╩══════════╩════════╝
   */


  private def encodeKey(index: PandadbIndex) = MetaDataSerializer.encodeNodePropertyIndexMetaKey(index.id, index.labelId, index.propertyIds.toArray)

  private def encodeValue(index: PandadbIndex) = MetaDataSerializer.encodeNodePropertyIndexMetaValue(index.status, index.driver)

  def add(index: PandadbIndex): Unit = {
    db.put(encodeKey(index), encodeValue(index))
  }

  def delete(index: PandadbIndex): Unit = {
    db.delete(encodeKey(index))
  }

  def changeStatus(index: PandadbIndex, status: Int): PandadbIndex = {
    val newIndex =  PandadbIndex(index.id, index.labelId, index.propertyIds, status, index.driver)
    db.put(encodeKey(newIndex), encodeValue(newIndex))
    newIndex
  }

  def getAll(): mutable.ListBuffer[PandadbIndex] = {
    val all = mutable.ListBuffer[PandadbIndex]()
    LoanPattern.withResource(db.newIterator()){
      iter => {
        iter.seekToFirst()
        while (iter.isValid) {
          val (id, labelId, propertyIds) = MetaDataSerializer.decodeNodePropertyIndexMetaKey(iter.key())
          val (status, driver) = MetaDataSerializer.decodeNodePropertyIndexMetaValue(iter.value())
          val index = PandadbIndex(id, labelId, propertyIds.toSet, status, driver)
          logger.debug(s"existing $index detected")
          all.append(index)
          iter.next()
        }
        all
      }
    }
  }
}


