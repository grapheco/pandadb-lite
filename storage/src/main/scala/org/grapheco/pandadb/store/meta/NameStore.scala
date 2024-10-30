package org.grapheco.pandadb.store.meta

import org.grapheco.pandadb.serializer.{BaseSerializer, MetaDataSerializer}
import org.grapheco.pandadb.store.storage.KeyValueDB
import org.grapheco.pandadb.util.LoanPattern

import java.util.concurrent.atomic.AtomicInteger
import scala.collection.concurrent.TrieMap
/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 12:21 下午 2022/2/1
 * @Modified By:
 */
trait NameStore {
  val db: KeyValueDB
  val initInt: Int
  val key2ByteArrayFunc: (Int) => Array[Byte]
  val keyPrefixFunc: () => Array[Byte]

  var idGenerator: AtomicInteger = new AtomicInteger(initInt)
  var mapString2Int: TrieMap[String, Int] = TrieMap[String, Int]()
  var mapInt2String: TrieMap[Int, String] = TrieMap[Int, String]()

  private def addToDB(labelName: String): Int = synchronized {
    if(mapString2Int.get(labelName).isDefined){
      mapString2Int.get(labelName).get
    }else{
      val id = idGenerator.incrementAndGet()
      mapString2Int += labelName -> id
      mapInt2String += id -> labelName
      val key = key2ByteArrayFunc(id)
      db.put(key, BaseSerializer.encodeString(labelName))
      id
    }
  }

  def key(id: Int): Option[String] = mapInt2String.get(id)

  def id(labelName: String): Option[Int] = mapString2Int.get(labelName)

  def getOrAddId(labelName: String): Int =
    id(labelName).getOrElse(addToDB(labelName))

  def ids(keys: Set[String]): Set[Int] = {
    val newIds = keys.map {
      key =>
        val opt = mapString2Int.get(key)
        if (opt.isDefined) {
          opt.get
        }
        else {
          addToDB(key)
        }
    }
    newIds
  }

  def delete(labelName: String): Unit = synchronized {
    val id = mapString2Int.get(labelName)
    if(id.isDefined){
      mapString2Int -= labelName
      mapInt2String -= id.get
      val key = key2ByteArrayFunc(id.get)
      db.delete(key)
    }
  }

  // todo: This func should be confirmed.
  def loadAll(): Unit = {
    idGenerator = new AtomicInteger(initInt)
    mapString2Int = TrieMap[String, Int]()
    mapInt2String = TrieMap[Int, String]()
    var maxId: Int = initInt
    val prefix = keyPrefixFunc()
    LoanPattern.withResource(db.newIterator()){
      iter =>{
        iter.seek(prefix)
        while (iter.isValid && iter.key().startsWith(prefix)) {
          val key = iter.key()
          val id = MetaDataSerializer.decodeNameIdFromMetaKey(key)
          if (maxId < id) maxId = id
          val name = BaseSerializer.decodeStringWithFlag(db.get(key))
          mapString2Int += name -> id
          mapInt2String += id -> name
          iter.next()
        }
        idGenerator.set(maxId)
      }
    }
  }

  def close(): Unit = {
    db.close()
  }
}
