package org.grapheco.pandadb.store.index

import org.grapheco.pandadb.serializer.{BaseSerializer, MetaDataSerializer}
import org.grapheco.pandadb.store.meta.TypeManager.KeyType
import org.grapheco.pandadb.store.storage.KeyValueDB

import scala.collection.mutable

class IndexStore(db: KeyValueDB) {

  val allIndexes = getAll()

  private def encodeKey(index: Index) = MetaDataSerializer.encodeNodePropertyIndexMetaKey(index.labelId, index.propertyIds.toArray, index.name)

  def add(index: Index): Unit = {
    val driverName: String = index.metaData.get("driver").get.asInstanceOf[String]
    db.put(encodeKey(index), BaseSerializer.encodeString(driverName))
    allIndexes.append(index)
  }

  def delete(index: Index): Unit = {
    db.delete(encodeKey(index))
    allIndexes.remove(allIndexes.indexOf(index))
  }

  private def getAll(): mutable.ListBuffer[Index] = {
    val all = mutable.ListBuffer[Index]()
    db.newIterator()
    val iter = db.newIterator()
    val prefix = Array(KeyType.NodePropertyIndexMeta.id.toByte)
    iter.seek(prefix)
    while (iter.isValid && iter.key().startsWith(prefix)) {
      val (labelId, propertyIds, name) = MetaDataSerializer.decodeNodePropertyIndexMetaKey(iter.key())
      val index = Index(name, labelId, propertyIds.toSet, Map{"driver"->BaseSerializer.decodeStringWithFlag(iter.value())})
      all.append(index)
      iter.next()
    }
    all
  }

  def close(): Unit = {
    db.close()
  }

}


