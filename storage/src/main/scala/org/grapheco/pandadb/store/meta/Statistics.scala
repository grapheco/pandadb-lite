package org.grapheco.pandadb.store.meta

import org.grapheco.pandadb.serializer.{BaseSerializer, ByteUtils}
import org.grapheco.pandadb.store.meta.Statistics._
import org.grapheco.pandadb.store.node.NodeStoreSPI
import org.grapheco.pandadb.store.relationship.RelationStoreSPI
import org.grapheco.pandadb.store.storage.KeyValueDB

import java.util.concurrent.atomic.AtomicLong
import scala.collection.mutable

/**
 * @program: PandaDB-Embedded
 * @description:
 * @author: LiamGao
 * @create: 2022-03-17 16:37
 */
object Statistics {
  val NODESCOUNT: Byte = 1
  val RELATIONSCOUNT: Byte = 2
  val NODECOUNTBYLABEL: Byte = 3
  val RELATIONCOUNTBYTYPE: Byte = 4
  val PROPERTYCOUNTBYINDEX: Byte = 5

  val emptyLong: Array[Byte] = BaseSerializer.encodeLong(0)
}

class Statistics(db: KeyValueDB, nodeStore: NodeStoreSPI, relationshipStore: RelationStoreSPI) {

  //  val db: KeyValueDB = RocksDBStorage.getDB(s"${path}/${DBNameMap.statisticsDB}", rocksdbConfigPath = rocksdbCfgPath)

  private var _allNodesCount: AtomicLong = new AtomicLong(-1)
  private var _allRelationCount: AtomicLong = new AtomicLong(-1)
  private var _nodeCountByLabel: mutable.Map[Int, Long] = mutable.Map[Int, Long]()
  private var _relationCountByType: mutable.Map[Int, Long] = mutable.Map[Int, Long]()
  private var _propertyCountByIndex: mutable.Map[Int, Long] = mutable.Map[Int, Long]()

  //    private var _nodeCountByLabel: ConcurrentHashMap[Int, Long] = new ConcurrentHashMap[Int, Long]()
  //    private var _relationCountByType: ConcurrentHashMap[Int, Long] = new ConcurrentHashMap[Int, Long]()
  //    private var _propertyCountByIndex: ConcurrentHashMap[Int, Long] = new ConcurrentHashMap[Int, Long]()


  def getNodeLabelCountMap: Map[Int, Long] = _nodeCountByLabel.toMap

  def getRelationTypeCountMap: Map[Int, Long] = _relationCountByType.toMap

  private def getKey(prefix: Byte, key: Int): Array[Byte] = {
    val res = new Array[Byte](5)
    ByteUtils.setByte(res, 0, prefix)
    ByteUtils.setInt(res, 1, key)
    res
  }

  private def getValue(key: Array[Byte]): Option[Array[Byte]] = {
    Option(db.get(key))
  }

  private def getMap(prefix: Array[Byte]): mutable.Map[Int, Long] = {
    val res = mutable.Map[Int, Long]()
    val iter = db.newIterator()
    iter.seek(prefix)
    while (iter.isValid && iter.key().startsWith(prefix)) {
      res += ByteUtils.getInt(iter.key(), prefix.length) -> BaseSerializer.decodeLong(iter.value(), 0)
      iter.next()
    }
    res
  }

  def init(): Unit = {
    _allNodesCount.set(BaseSerializer.decodeLong(getValue(Array(NODESCOUNT)).getOrElse(emptyLong), 0))
    _allRelationCount.set(BaseSerializer.decodeLong(getValue(Array(RELATIONSCOUNT)).getOrElse(emptyLong), 0))
    _nodeCountByLabel.clear()
    _relationCountByType.clear()
    _propertyCountByIndex.clear()
    _nodeCountByLabel = getMap(Array(NODECOUNTBYLABEL))
    _relationCountByType = getMap(Array(RELATIONCOUNTBYTYPE))
    _propertyCountByIndex = getMap(Array(PROPERTYCOUNTBYINDEX))
  }

  def flush(): Unit = this.synchronized {
    db.put(Array(NODESCOUNT), BaseSerializer.encodeLong(_allNodesCount.get()))
    db.put(Array(RELATIONSCOUNT), BaseSerializer.encodeLong(_allRelationCount.get()))
    _nodeCountByLabel.foreach {
      kv =>
        db.put(getKey(NODECOUNTBYLABEL, kv._1), BaseSerializer.encodeLong(kv._2))
    }
    _relationCountByType.foreach {
      kv =>
        db.put(getKey(RELATIONCOUNTBYTYPE, kv._1), BaseSerializer.encodeLong(kv._2))
    }
    _propertyCountByIndex.foreach {
      kv =>
        db.put(getKey(PROPERTYCOUNTBYINDEX, kv._1), BaseSerializer.encodeLong(kv._2))
    }
    db.flush()
  }

  def nodeCount: Long = _allNodesCount.get()

  def nodeCount_=(count: Long): Unit = _allNodesCount.set(count)

  def increaseNodeCount(count: Long): Unit = _allNodesCount.addAndGet(count)

  def decreaseNodes(count: Long): Unit = _allNodesCount.addAndGet(-count)

  def relationCount: Long = _allRelationCount.get()

  def relationCount_=(count: Long): Unit = _allRelationCount.set(count)

  def increaseRelationCount(count: Long): Unit = _allRelationCount.addAndGet(count)

  def decreaseRelations(count: Long): Unit = _allRelationCount.addAndGet(-count)

  def getNodeLabelCountByName(labelName: String): Option[Long] = _nodeCountByLabel.get(nodeStore.getLabelId(labelName).get)

  def getNodeLabelCount(labelId: Int): Option[Long] = _nodeCountByLabel.get(labelId)

  def setNodeLabelCount(labelId: Int, count: Long): Unit = this.synchronized {
    _nodeCountByLabel += labelId -> count
  }

  def increaseNodeLabelCount(labelId: Int, count: Long): Unit = this.synchronized {
    _nodeCountByLabel += labelId -> (_nodeCountByLabel.getOrElse(labelId, 0L) + count)
  }

  def decreaseNodeLabelCount(labelId: Int, count: Long): Unit = this.synchronized {
    _nodeCountByLabel += labelId -> (_nodeCountByLabel.getOrElse(labelId, 0L) - count)
  }

  def getRelationTypeCountByName(typeName: String): Option[Long] = _relationCountByType.get(relationshipStore.getRelationTypeId(typeName).get)

  def getRelationTypeCount(typeId: Int): Option[Long] = _relationCountByType.get(typeId)

  def setRelationTypeCount(typeId: Int, count: Long): Unit = this.synchronized {
    _relationCountByType += typeId -> count
  }

  def increaseRelationTypeCount(typeId: Int, count: Long): Unit = this.synchronized {
    _relationCountByType += typeId -> (_relationCountByType.getOrElse(typeId, 0L) + count)
  }

  def decreaseRelationLabelCount(typeId: Int, count: Long): Unit = this.synchronized {
    _relationCountByType += typeId -> (_relationCountByType.getOrElse(typeId, 0L) - count)
  }

  def getIndexPropertyCount(indexId: Int): Option[Long] = _propertyCountByIndex.get(indexId)

  def setIndexPropertyCount(indexId: Int, count: Long): Unit = this.synchronized {
    _propertyCountByIndex += indexId -> count
  }

  def increaseIndexPropertyCount(indexId: Int, count: Long): Unit = this.synchronized {
    _propertyCountByIndex += indexId -> (_propertyCountByIndex.getOrElse(indexId, 0L) + count)
  }

  def decreaseIndexPropertyCount(indexId: Int, count: Long): Unit = this.synchronized {
    _propertyCountByIndex += indexId -> (_propertyCountByIndex.getOrElse(indexId, 0L) - count)
  }

  def close(): Unit = db.close()
}
