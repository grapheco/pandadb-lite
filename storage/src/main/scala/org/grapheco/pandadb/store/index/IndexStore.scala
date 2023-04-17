package org.grapheco.pandadb.store.index

import org.grapheco.pandadb.serializer.MetaDataSerializer
import org.grapheco.pandadb.store.meta.TypeManager.KeyType
import org.grapheco.pandadb.store.storage.KeyValueDB
import org.grapheco.pandadb.util.Logging

import scala.collection.mutable

class IndexStore(db: KeyValueDB) extends Logging {

  private def encodeKey(index: Index) = MetaDataSerializer.encodeNodePropertyIndexMetaKey(index.labelId, index.propertyIds.toArray)

  private def encodeValue(index: Index) = MetaDataSerializer.encodeNodePropertyIndexMetaValue(index.name, index.status, index.driver)

  def add(index: Index): Unit = {
    db.put(encodeKey(index), encodeValue(index))
  }

  def delete(index: Index): Unit = {
    db.delete(encodeKey(index))
  }

  def changeStatus(index: Index, status: Int): Index = {
    val newIndex =  Index(index.name, index.labelId, index.propertyIds, status, index.driver)
    db.put(encodeKey(newIndex), encodeValue(newIndex))
    newIndex
  }

  def getAll(): mutable.ListBuffer[Index] = {
    val all = mutable.ListBuffer[Index]()
    db.newIterator()
    val iter = db.newIterator()
    val prefix = Array(KeyType.NodePropertyIndexMeta.id.toByte)
    iter.seek(prefix)
    while (iter.isValid && iter.key().startsWith(prefix)) {
      val (labelId, propertyIds) = MetaDataSerializer.decodeNodePropertyIndexMetaKey(iter.key())
      val (name, status, driver) = MetaDataSerializer.decodeNodePropertyIndexMetaValue(iter.value())
      val index = Index(name, labelId, propertyIds.toSet, status, driver)
      logger.debug(s"detect existing index $index")
      all.append(index)
      iter.next()
    }
    all
  }

  def close(): Unit = {
    db.close()
  }

}


