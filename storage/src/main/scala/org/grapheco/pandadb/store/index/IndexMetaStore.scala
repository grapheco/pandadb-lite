package org.grapheco.pandadb.store.index

import org.grapheco.pandadb.serializer.MetaDataSerializer
import org.grapheco.pandadb.store.meta.TypeManager.KeyType
import org.grapheco.pandadb.store.storage.KeyValueDB
import org.grapheco.pandadb.store.meta.IdGenerator
import org.grapheco.pandadb.util.Logging

import scala.collection.mutable

class IndexMetaStore(db: KeyValueDB) extends Logging {

  /**
   * Index MetaData
   *
   * ╔═══════════════╦═════════════════════════════════╗
   * ║      key      ║              value              ║
   * ╠═══════╦═══════╬═════════════╦══════════╦════════╣
   * ║ label ║ props ║   indexId   ║  status  ║ driver ║
   * ╚═══════╩═══════╩═════════════╩══════════╩════════╝
   */

  private def encodeKey(index: PandadbIndex) = MetaDataSerializer.encodeNodePropertyIndexMetaKey(index.labelId, index.propertyIds.toArray)

  private def encodeValue(index: PandadbIndex) = MetaDataSerializer.encodeNodePropertyIndexMetaValue(index.id, index.status, index.driver)

  private val indexIdGenerator = new IdGenerator(db, 200)

  def getPandaDBIndexId(): Int = indexIdGenerator.nextId().toInt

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
    db.newIterator()
    val iter = db.newIterator()
    val prefix = Array(KeyType.NodePropertyIndexMeta.id.toByte)
    iter.seek(prefix)
    while (iter.isValid && iter.key().startsWith(prefix)) {
      val (labelId, propertyIds) = MetaDataSerializer.decodeNodePropertyIndexMetaKey(iter.key())
      val (id, status, driver) = MetaDataSerializer.decodeNodePropertyIndexMetaValue(iter.value())
      val index = PandadbIndex(id, labelId, propertyIds.toSet, status, driver)
      logger.debug(s"existing $index detected")
      all.append(index)
      iter.next()
    }
    all
  }

  def close(): Unit = {
    db.close()
  }

}


