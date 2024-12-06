package org.grapheco.pandadb.store.meta

import org.grapheco.pandadb.serializer.{BaseSerializer, ByteUtils}
import org.grapheco.pandadb.store.meta.StatisticsStoreAPI._
import org.grapheco.pandadb.store.node.NodeStoreAPI
import org.grapheco.pandadb.store.relationship.RelationshipStoreAPI
import org.grapheco.pandadb.store.storage.RocksDBStorage
import org.grapheco.pandadb.store.transaction.InternalTransaction
import org.grapheco.pandadb.util.{LoanPattern, Logging}

import java.util.concurrent.atomic.AtomicLong
import scala.collection.concurrent.TrieMap

/**
 * @Author renhao
 * @Description:
 * @Data 2024/8/10 02:14
 * @Modified By:
 */

object StatisticsStoreAPI {
  val NODESCOUNT: Byte = 1
  val RELATIONSCOUNT: Byte = 2
  val NODECOUNTBYLABEL: Byte = 3
  val RELATIONCOUNTBYTYPE: Byte = 4
  val PROPERTYCOUNTBYINDEX: Byte = 5
  val NODEPROPCOUNTBYID: Byte = 6
  val RELPROPCOUNTBYID: Byte = 7
  val BLOBCOUNT: Byte =8

  val emptyLong: Array[Byte] = BaseSerializer.encodeLong(0)

  def checkKeyAndIncrease(map: TrieMap[Int, AtomicLong], key: Int, count: Long): Unit = {
    map.put(key,new AtomicLong(map.getOrElse(key, new AtomicLong(0L)).addAndGet(count)) )
  }
  def mergeMap(currentMap: TrieMap[Int, AtomicLong], originalMap:TrieMap[Int, AtomicLong], localMap:TrieMap[Int, AtomicLong]): Unit = this.synchronized {
    localMap.keys.map(key=>{
      (key, localMap.get(key).get.get()-originalMap.getOrElse(key, new AtomicLong(0L)).get())
    }).map(kv => {
      if(currentMap.keySet.contains(kv._1)){
        currentMap.get(kv._1).get.addAndGet(kv._2)
      }else{
        currentMap.put(kv._1, new AtomicLong(kv._2))
      }
    })
  }

  def mergeAtomicLong(count: AtomicLong, originalCount: Long, localCount: AtomicLong): Unit = this.synchronized {
    count.addAndGet(localCount.get()-originalCount)
  }
}

class StatisticsStoreAPI(val db: RocksDBStorage, nodeStore: NodeStoreAPI, relationshipStore: RelationshipStoreAPI) extends Logging {

  private final val _allNodesCount: AtomicLong = new AtomicLong(-1)
  private final val _allRelationCount: AtomicLong = new AtomicLong(-1)
  private final val _allBlobCount: AtomicLong = new AtomicLong(-1)
  private final val _nodeCountByLabel: TrieMap[Int, AtomicLong] = TrieMap[Int, AtomicLong]()
  private final val _relationCountByType: TrieMap[Int, AtomicLong] = TrieMap[Int, AtomicLong]()
  private final val _propertyCountByIndex: TrieMap[Int, AtomicLong] = TrieMap[Int, AtomicLong]()

  private val _nodePropCountById: TrieMap[Int, AtomicLong] = TrieMap[Int, AtomicLong]()
  private val _relPropCountById: TrieMap[Int, AtomicLong] = TrieMap[Int, AtomicLong]()

  def zero(): Unit = {
    _allNodesCount.addAndGet(-_allNodesCount.get()-1)
    _allRelationCount.addAndGet(-_allRelationCount.get()-1)
    _allBlobCount.addAndGet(-_allBlobCount.get()-1)
    _nodeCountByLabel.foreach(kv=>kv._2.addAndGet(-kv._2.get()))
    _relationCountByType.foreach(kv=>kv._2.addAndGet(-kv._2.get()))
    _propertyCountByIndex.foreach(kv=>kv._2.addAndGet(-kv._2.get()))
    _nodePropCountById.foreach(kv=>kv._2.addAndGet(-kv._2.get()))
    _relPropCountById.foreach(kv=>kv._2.addAndGet(-kv._2.get()))
  }

  def init(): Unit = {
    _allNodesCount.set(BaseSerializer.decodeLong(getValue(Array(NODESCOUNT)).getOrElse(emptyLong), 0))
    _allRelationCount.set(BaseSerializer.decodeLong(getValue(Array(RELATIONSCOUNT)).getOrElse(emptyLong), 0))
    _allBlobCount.set(BaseSerializer.decodeLong(getValue(Array(BLOBCOUNT)).getOrElse(emptyLong), 0))
    _nodeCountByLabel.clear()
    _relationCountByType.clear()
    _propertyCountByIndex.clear()
    _nodePropCountById.clear()
    _relPropCountById.clear()
    getMap(Array(NODECOUNTBYLABEL)).foreach(kv=> checkKeyAndIncrease(_nodeCountByLabel, kv._1,kv._2.get() ))
    getMap(Array(RELATIONCOUNTBYTYPE)).foreach(kv=> checkKeyAndIncrease(_relationCountByType, kv._1,kv._2.get() ))
    getMap(Array(PROPERTYCOUNTBYINDEX)).foreach(kv=> checkKeyAndIncrease(_propertyCountByIndex, kv._1,kv._2.get() ))
    getMap(Array(NODEPROPCOUNTBYID)).foreach(kv=> checkKeyAndIncrease(_nodePropCountById, kv._1,kv._2.get() ))
    getMap(Array(RELPROPCOUNTBYID)).foreach(kv=> checkKeyAndIncrease(_relPropCountById, kv._1,kv._2.get() ))
  }

  private def getValue(key: Array[Byte]): Option[Array[Byte]] = {
    Option(db.get(key))
  }

  private def getMap(prefix: Array[Byte]): TrieMap[Int, AtomicLong] = {
    val res = TrieMap[Int, AtomicLong]()
    LoanPattern.withResource(db.newIterator()){
      iter => {
        iter.seek(prefix)
        while (iter.isValid && iter.key().startsWith(prefix)) {
          res += ByteUtils.getInt(iter.key(), prefix.length) -> new AtomicLong(BaseSerializer.decodeLong(iter.value(), 0))
          iter.next()
        }
        res
      }
    }
  }

  def close(): Unit = db.close()

  def newTransaction(): StatisticsTransaction = {
    new StatisticsTransaction(db, _allNodesCount, _allRelationCount, _allBlobCount, _nodeCountByLabel
      , _relationCountByType, _propertyCountByIndex, _nodePropCountById, _relPropCountById
      , nodeStore, relationshipStore)
  }
}

class StatisticsTransaction(db: RocksDBStorage,_allNodesCount: AtomicLong, _allRelationCount:AtomicLong, _allBlobCount:AtomicLong
                            , _nodeCountByLabel: TrieMap[Int, AtomicLong],_relationCountByType: TrieMap[Int, AtomicLong]
                           ,_propertyCountByIndex: TrieMap[Int, AtomicLong], _nodePropCountById: TrieMap[Int, AtomicLong]
                           ,_relPropCountById: TrieMap[Int, AtomicLong], nodeStore: NodeStoreAPI, relationshipStore: RelationshipStoreAPI)
  extends InternalTransaction with Logging{

  private var isUpdate: Boolean = false

  private val _allNodesCountLocal: AtomicLong = new AtomicLong(_allNodesCount.get())
  private val _allRelationCountLocal: AtomicLong = new AtomicLong(_allRelationCount.get())
  private val _allBlobCountLocal: AtomicLong = new AtomicLong(_allBlobCount.get())

  private val _nodeCountByLabelLocal: TrieMap[Int, AtomicLong] = _nodeCountByLabel.clone()
  private val _relationCountByTypeLocal: TrieMap[Int, AtomicLong] = _relationCountByType.clone()
  private val _propertyCountByIndexLocal: TrieMap[Int, AtomicLong] = _propertyCountByIndex.clone()

  private val _nodePropCountByIdLocal: TrieMap[Int, AtomicLong] = _nodePropCountById.clone()
  private val _relPropCountByIdLocal: TrieMap[Int, AtomicLong] = _relPropCountById.clone()

  def getNodeLabelCountMap: Map[Int, Long] = _nodeCountByLabelLocal.map(kv=>(kv._1, kv._2.get())).toMap
  def getNodeLabelNameCountMap: Map[String, Long] = {
    getNodeLabelCountMap.map(x => {
      val labelName = nodeStore.getLabelName(x._1).get
      (labelName, x._2)
    }).filter(x=>x._2!=0L)
  }

  def getRelationTypeCountMap: Map[Int, Long] = _relationCountByTypeLocal.map(kv=>(kv._1, kv._2.get())).toMap
  def getRelationTypeNameCountMap: Map[String, Long] =
    getRelationTypeCountMap.map(x => (relationshipStore.getRelationTypeName(x._1).get, x._2))

  def getPropertyCountByIndex: Map[Int, Long] = _propertyCountByIndexLocal.map(kv=>(kv._1, kv._2.get())).toMap

  def getNodePropCountById: Map[Int, Long] = _nodePropCountByIdLocal.map(kv=>(kv._1, kv._2.get())).toMap

  def getRelPropCountById: Map[Int, Long] = _relPropCountByIdLocal.map(kv=>(kv._1, kv._2.get())).toMap

  def getNodePropCountByName: Map[String, Long] = _nodePropCountByIdLocal.map(kv=>(nodeStore.getPropertyKeyName(kv._1).get, kv._2.get())).toMap

  def getRelPropCountByName: Map[String, Long] = _relPropCountByIdLocal.map(kv=>(relationshipStore.getPropertyKeyName(kv._1).get, kv._2.get())).toMap

  def blobCount: Long = _allBlobCountLocal.get()
  def nodeCount: Long = _allNodesCountLocal.get()
  def relationCount: Long = _allRelationCountLocal.get()
  def getNodeLabelCountByName(labelName: String): Option[Long] = nodeStore.getLabelId(labelName).flatMap(_nodeCountByLabelLocal.get(_).map(_.get()))
  def getNodeLabelCount(labelId: Int): Option[Long] = _nodeCountByLabelLocal.get(labelId).map(_.get())
  def getRelationTypeCountByName(typeName: String): Option[Long] = {
    relationshipStore.getRelationTypeId(typeName).flatMap(_relationCountByTypeLocal.get(_).map(_.get()))
  }
  def getRelationTypeCount(typeId: Int): Option[Long] = _relationCountByTypeLocal.get(typeId).map(_.get())
  def getNodePropCountByPropId(propertyId: Int): Option[Long] = _nodePropCountByIdLocal.get(propertyId).map(_.get())

  def getNodePropCountByPropName(propName: String): Option[Long] =
    nodeStore.getPropertyKeyId(propName).flatMap(_nodePropCountByIdLocal.get(_).map(_.get()))
  def getRelPropCountByPropId(propertyId: Int): Option[Long] = _relPropCountByIdLocal.get(propertyId).map(_.get())

  def getRelPropCountByPropName(propName: String): Option[Long] =
    relationshipStore.getPropertyKeyId(propName).flatMap(_relPropCountByIdLocal.get(_).map(_.get()))

  def getIndexPropertyCount(indexId: Int): Option[Long] = _propertyCountByIndexLocal.get(indexId).map(_.get())

  class UpdateTask{
    isUpdate = true

    def blobCount: Long = _allBlobCountLocal.get()
    def blobCount_=(count: Long): Unit = _allBlobCountLocal.set(count)

    def increaseBlobCount(count: Long): Unit = _allBlobCountLocal.addAndGet(count)

    def decreaseBlobs(count: Long): Unit = _allBlobCountLocal.addAndGet(-count)

    def nodeCount: Long = _allNodesCountLocal.get()
    def nodeCount_=(count: Long): Unit = _allNodesCountLocal.set(count)

    def increaseNodeCount(count: Long): Unit = _allNodesCountLocal.addAndGet(count)

    def decreaseNodes(count: Long): Unit = _allNodesCountLocal.addAndGet(-count)

    def relationCount: Long = _allRelationCountLocal.get()
    def relationCount_=(count: Long): Unit = _allRelationCountLocal.set(count)

    def increaseRelationCount(count: Long): Unit = _allRelationCountLocal.addAndGet(count)

    def decreaseRelations(count: Long): Unit = _allRelationCountLocal.addAndGet(-count)

    def setNodeLabelCount(labelId: Int, count: Long): Unit =  {
      _nodeCountByLabelLocal += labelId -> new AtomicLong(count)
    }

    def increaseNodeLabelCount(labelId: Int, count: Long): Unit =  {
      checkKeyAndIncrease(_nodeCountByLabelLocal, labelId, count)
    }

    def decreaseNodeLabelCount(labelId: Int, count: Long): Unit = {
      checkKeyAndIncrease(_nodeCountByLabelLocal, labelId, -count)
    }

    def setRelationTypeCount(typeId: Int, count: Long): Unit =  {
      _relationCountByTypeLocal += typeId -> new AtomicLong(count)
    }

    def increaseRelationTypeCount(typeId: Int, count: Long): Unit = {
      checkKeyAndIncrease(_relationCountByTypeLocal, typeId, count)
    }

    def decreaseRelationLabelCount(typeId: Int, count: Long): Unit =  {
      checkKeyAndIncrease(_relationCountByTypeLocal, typeId, -count)
    }

    def setNodePropCountById(propertyId: Int, count: Long): Unit ={
      _nodePropCountByIdLocal += propertyId -> new AtomicLong(count)
    }

    def increaseNodePropCountById(propertyId: Int, count: Long): Unit ={
      checkKeyAndIncrease(_nodePropCountByIdLocal, propertyId, count)
    }

    def decreaseNodePropCountById(propertyId: Int, count: Long): Unit ={
      checkKeyAndIncrease(_nodePropCountByIdLocal, propertyId, -count)
    }

    def setRelPropCountById(propertyId: Int, count: Long): Unit = {
      _relPropCountByIdLocal += propertyId -> new AtomicLong(count)
    }

    def increaseRelPropCountById(propertyId: Int, count: Long): Unit = {
      checkKeyAndIncrease(_relPropCountByIdLocal, propertyId, count)
    }

    def decreaseRelPropCountById(propertyId: Int, count: Long): Unit = {
      checkKeyAndIncrease(_relPropCountByIdLocal, propertyId, -count)
    }

    def setIndexPropertyCount(indexId: Int, count: Long): Unit =  {
      _propertyCountByIndexLocal += indexId -> new AtomicLong(count)
    }

    def increaseIndexPropertyCount(indexId: Int, count: Long): Unit =  {
      checkKeyAndIncrease(_propertyCountByIndexLocal, indexId, count)
    }

    def decreaseIndexPropertyCount(indexId: Int, count: Long): Unit =  {
      checkKeyAndIncrease(_propertyCountByIndexLocal, indexId, -count)
    }
  }

  lazy val updateTask = new UpdateTask

  override def close(): Unit = active=false


  private var active: Boolean = true
  private val originalNodeCounts: TrieMap[Int, AtomicLong] = _nodeCountByLabelLocal.clone()
  private val originalRelationCounts: TrieMap[Int, AtomicLong] = _relationCountByTypeLocal.clone()
  private val originalPropCounts: TrieMap[Int, AtomicLong] = _propertyCountByIndexLocal.clone()
  private val originalNodePropCounts: TrieMap[Int, AtomicLong] = _nodePropCountByIdLocal.clone()
  private val originalRelPropCounts: TrieMap[Int, AtomicLong] = _relPropCountByIdLocal.clone()
  private val originalNodeCount: Long = _allNodesCountLocal.get()
  private val originalRelationCount: Long = _allRelationCountLocal.get()
  private val originalBlobCount: Long = _allBlobCountLocal.get()

  private def getKey(prefix: Byte, key: Int): Array[Byte] = {
    val res = new Array[Byte](5)
    ByteUtils.setByte(res, 0, prefix)
    ByteUtils.setInt(res, 1, key)
    res
  }

  def flush(): Unit = {
    db.put(Array(NODESCOUNT), BaseSerializer.encodeLong(_allNodesCount.get()))
    db.put(Array(RELATIONSCOUNT), BaseSerializer.encodeLong(_allRelationCount.get()))
    db.put(Array(BLOBCOUNT), BaseSerializer.encodeLong(_allBlobCount.get()))
    _nodeCountByLabel.foreach {
      kv =>
        db.put(getKey(NODECOUNTBYLABEL, kv._1), BaseSerializer.encodeLong(kv._2.get()))
    }
    _relationCountByType.foreach {
      kv =>
        db.put(getKey(RELATIONCOUNTBYTYPE, kv._1), BaseSerializer.encodeLong(kv._2.get()))
    }
    _propertyCountByIndex.foreach {
      kv =>
        db.put(getKey(PROPERTYCOUNTBYINDEX, kv._1), BaseSerializer.encodeLong(kv._2.get()))
    }
    _nodePropCountById.foreach {
      kv =>
        db.put(getKey(NODEPROPCOUNTBYID, kv._1), BaseSerializer.encodeLong(kv._2.get()))
    }
    _relPropCountById.foreach {
      kv =>
        db.put(getKey(RELPROPCOUNTBYID, kv._1), BaseSerializer.encodeLong(kv._2.get()))
    }
    db.flush()
  }

  override def commit(): Unit = this.synchronized {
    active = false
    mergeMap(_nodeCountByLabel, originalNodeCounts, _nodeCountByLabelLocal)
    mergeMap(_relationCountByType, originalRelationCounts, _relationCountByTypeLocal)
    mergeMap(_propertyCountByIndex, originalPropCounts, _propertyCountByIndexLocal)
    mergeMap(_nodePropCountById, originalNodePropCounts, _nodePropCountByIdLocal)
    mergeMap(_relPropCountById, originalRelPropCounts, _relPropCountByIdLocal)

    mergeAtomicLong(_allNodesCount, originalNodeCount, _allNodesCountLocal)
    mergeAtomicLong(_allRelationCount, originalRelationCount, _allRelationCountLocal)
    mergeAtomicLong(_allBlobCount, originalBlobCount, _allBlobCountLocal)
    if(isUpdate==true) flush()
  }
  override def rollback(): Unit = active = false
}
