//package org.grapheco.pandadb.store.meta
//
//import org.grapheco.pandadb.serializer.{BaseSerializer, ByteUtils}
//import org.grapheco.pandadb.store.meta.StatisticsStoreAPI._
//import org.grapheco.pandadb.store.node.NodeStoreAPI
//import org.grapheco.pandadb.store.relationship.RelationshipStoreAPI
//import org.grapheco.pandadb.store.storage.RocksDBStorage
//import org.grapheco.pandadb.store.transaction.InternalTransaction
//import org.grapheco.pandadb.util.Logging
//
//import java.util.concurrent.atomic.AtomicLong
//import java.util.concurrent.locks.ReentrantLock
//import scala.collection.concurrent.TrieMap
//
///**
// * @program: PandaDB-Embedded
// * @description:
// * @author: LiamGao
// * @create: 2022-03-17 16:37
// */
//object StatisticsStoreAPI {
//  val NODESCOUNT: Byte = 1
//  val RELATIONSCOUNT: Byte = 2
//  val NODECOUNTBYLABEL: Byte = 3
//  val RELATIONCOUNTBYTYPE: Byte = 4
//  val PROPERTYCOUNTBYINDEX: Byte = 5
//  val NODEPROPCOUNTBYID: Byte = 6
//  val RELPROPCOUNTBYID: Byte = 7
//  val BLOBCOUNT: Byte =8
//
//  val emptyLong: Array[Byte] = BaseSerializer.encodeLong(0)
//}
//
//class StatisticsStoreAPI1(db: RocksDBStorage, nodeStore: NodeStoreAPI, relationshipStore: RelationshipStoreAPI) extends Logging {
//
//  private val lock = new ReentrantLock()
//
//  private val _allNodesCount: AtomicLong = new AtomicLong(-1)
//  private val _allRelationCount: AtomicLong = new AtomicLong(-1)
//  private val _allBlobCount: AtomicLong = new AtomicLong(-1)
//  private val _nodeCountByLabel: TrieMap[Int, AtomicLong] = TrieMap[Int, AtomicLong]()
//  private val _relationCountByType: TrieMap[Int, AtomicLong] = TrieMap[Int, AtomicLong]()
//  private val _propertyCountByIndex: TrieMap[Int, AtomicLong] = TrieMap[Int, AtomicLong]()
//
//  private val _nodePropCountById: TrieMap[Int, AtomicLong] = TrieMap[Int, AtomicLong]()
//  private val _relPropCountById: TrieMap[Int, AtomicLong] = TrieMap[Int, AtomicLong]()
//
//  def zero(): Unit = {
//    _allNodesCount.addAndGet(-_allNodesCount.get()-1)
//    _allRelationCount.addAndGet(-_allRelationCount.get()-1)
//    _allBlobCount.addAndGet(-_allBlobCount.get()-1)
//    _nodeCountByLabel.foreach(kv=>kv._2.addAndGet(-kv._2.get()))
//    _relationCountByType.foreach(kv=>kv._2.addAndGet(-kv._2.get()))
//    _propertyCountByIndex.foreach(kv=>kv._2.addAndGet(-kv._2.get()))
//    _nodePropCountById.foreach(kv=>kv._2.addAndGet(-kv._2.get()))
//    _relPropCountById.foreach(kv=>kv._2.addAndGet(-kv._2.get()))
//  }
//
//
//  def initLocalAtomicLongThreadValue(value: Long): ThreadLocal[AtomicLong] = {
//    ThreadLocal.withInitial(new java.util.function.Supplier[AtomicLong] {
//      override def get(): AtomicLong = new AtomicLong(value)
//    })
//  }
//
//  def initLocalTrieMapThreadValue(m: TrieMap[Int, AtomicLong]): ThreadLocal[TrieMap[Int, AtomicLong]] = {
//    ThreadLocal.withInitial(new java.util.function.Supplier[TrieMap[Int, AtomicLong]] {
//      override def get(): TrieMap[Int, AtomicLong] = m.clone()
//    })
//  }
//
//  private val _allNodesCountLocal: ThreadLocal[AtomicLong] = initLocalAtomicLongThreadValue(_allNodesCount.get())
//  private val _allRelationCountLocal: ThreadLocal[AtomicLong] = initLocalAtomicLongThreadValue(_allRelationCount.get())
//  private val _allBlobCountLocal: ThreadLocal[AtomicLong] = initLocalAtomicLongThreadValue(_allBlobCount.get())
//
//  private val _nodeCountByLabelLocal: ThreadLocal[TrieMap[Int, AtomicLong]] = initLocalTrieMapThreadValue(_nodeCountByLabel)
//  private val _relationCountByTypeLocal = initLocalTrieMapThreadValue(_relationCountByType)
//  private val _propertyCountByIndexLocal = initLocalTrieMapThreadValue(_propertyCountByIndex)
//
//  private val _nodePropCountByIdLocal = initLocalTrieMapThreadValue(_nodePropCountById)
//  private val _relPropCountByIdLocal = initLocalTrieMapThreadValue(_relPropCountById)
//
//  def snapshot(): Unit = {
//    println(_allNodesCountLocal.get())
//  }
//
//  def getNodeLabelCountMap: Map[Int, Long] = _nodeCountByLabelLocal.get().map(kv=>(kv._1, kv._2.get())).toMap
//  def getNodeLabelNameCountMap: Map[String, Long] =
//    getNodeLabelCountMap.map(x => (nodeStore.getLabelName(x._1).get, x._2)).filter(x=>x._2!=0L)
//
//  def getRelationTypeCountMap: Map[Int, Long] = _relationCountByTypeLocal.get().map(kv=>(kv._1, kv._2.get())).toMap
//  def getRelationTypeNameCountMap: Map[String, Long] =
//    getRelationTypeCountMap.map(x => (relationshipStore.getRelationTypeName(x._1).get, x._2))
//
//  def getPropertyCountByIndex: Map[Int, Long] = _propertyCountByIndexLocal.get().map(kv=>(kv._1, kv._2.get())).toMap
//
//  def getNodePropCountById: Map[Int, Long] = _nodePropCountByIdLocal.get().map(kv=>(kv._1, kv._2.get())).toMap
//
//  def getRelPropCountById: Map[Int, Long] = _relPropCountByIdLocal.get().map(kv=>(kv._1, kv._2.get())).toMap
//
//  def getNodePropCountByName: Map[String, Long] = _nodePropCountByIdLocal.get().map(kv=>(nodeStore.getPropertyKeyName(kv._1).get, kv._2.get())).toMap
//
//  def getRelPropCountByName: Map[String, Long] = _relPropCountByIdLocal.get().map(kv=>(relationshipStore.getPropertyKeyName(kv._1).get, kv._2.get())).toMap
//
//  private def getKey(prefix: Byte, key: Int): Array[Byte] = {
//    val res = new Array[Byte](5)
//    ByteUtils.setByte(res, 0, prefix)
//    ByteUtils.setInt(res, 1, key)
//    res
//  }
//
//  private def getValue(key: Array[Byte]): Option[Array[Byte]] = {
//    Option(db.get(key))
//  }
//
//  private def getMap(prefix: Array[Byte]): TrieMap[Int, AtomicLong] = {
//    val res = TrieMap[Int, AtomicLong]()
//    val iter = db.newIterator()
//    iter.seek(prefix)
//    while (iter.isValid && iter.key().startsWith(prefix)) {
//      res += ByteUtils.getInt(iter.key(), prefix.length) -> new AtomicLong(BaseSerializer.decodeLong(iter.value(), 0))
//      iter.next()
//    }
//    res
//  }
//
//  def init(): Unit = {
//    _allNodesCount.set(BaseSerializer.decodeLong(getValue(Array(NODESCOUNT)).getOrElse(emptyLong), 0))
//    _allRelationCount.set(BaseSerializer.decodeLong(getValue(Array(RELATIONSCOUNT)).getOrElse(emptyLong), 0))
//    _allBlobCount.set(BaseSerializer.decodeLong(getValue(Array(BLOBCOUNT)).getOrElse(emptyLong), 0))
//    _nodeCountByLabel.clear()
//    _relationCountByType.clear()
//    _propertyCountByIndex.clear()
//    _nodePropCountById.clear()
//    _relPropCountById.clear()
//    getMap(Array(NODECOUNTBYLABEL)).foreach(kv=> checkKeyAndIncrease(_nodeCountByLabel, kv._1,kv._2.get() ))
//    getMap(Array(RELATIONCOUNTBYTYPE)).foreach(kv=> checkKeyAndIncrease(_relationCountByType, kv._1,kv._2.get() ))
//    getMap(Array(PROPERTYCOUNTBYINDEX)).foreach(kv=> checkKeyAndIncrease(_propertyCountByIndex, kv._1,kv._2.get() ))
//    getMap(Array(NODEPROPCOUNTBYID)).foreach(kv=> checkKeyAndIncrease(_nodePropCountById, kv._1,kv._2.get() ))
//    getMap(Array(RELPROPCOUNTBYID)).foreach(kv=> checkKeyAndIncrease(_relPropCountById, kv._1,kv._2.get() ))
//  }
//
//  def flush(): Unit = {
//    db.put(Array(NODESCOUNT), BaseSerializer.encodeLong(_allNodesCount.get()))
//    db.put(Array(RELATIONSCOUNT), BaseSerializer.encodeLong(_allRelationCount.get()))
//    db.put(Array(BLOBCOUNT), BaseSerializer.encodeLong(_allBlobCount.get()))
//    _nodeCountByLabel.foreach {
//      kv =>
//        db.put(getKey(NODECOUNTBYLABEL, kv._1), BaseSerializer.encodeLong(kv._2.get()))
//    }
//    _relationCountByType.foreach {
//      kv =>
//        db.put(getKey(RELATIONCOUNTBYTYPE, kv._1), BaseSerializer.encodeLong(kv._2.get()))
//    }
//    _propertyCountByIndex.foreach {
//      kv =>
//        db.put(getKey(PROPERTYCOUNTBYINDEX, kv._1), BaseSerializer.encodeLong(kv._2.get()))
//    }
//    _nodePropCountById.foreach {
//      kv =>
//        db.put(getKey(NODEPROPCOUNTBYID, kv._1), BaseSerializer.encodeLong(kv._2.get()))
//    }
//    _relPropCountById.foreach {
//      kv =>
//        db.put(getKey(RELPROPCOUNTBYID, kv._1), BaseSerializer.encodeLong(kv._2.get()))
//    }
//
//    db.flush()
//  }
//
//  def blobCount: Long = _allBlobCountLocal.get().get()
//
//  def blobCount_=(count: Long): Unit = _allBlobCountLocal.get().set(count)
//
//  def increaseBlobCount(count: Long): Unit = _allBlobCountLocal.get().addAndGet(count)
//
//  def decreaseBlobs(count: Long): Unit = _allBlobCountLocal.get().addAndGet(-count)
//
//  def nodeCount: Long = _allNodesCountLocal.get().get()
//
//  def nodeCount_=(count: Long): Unit = _allNodesCountLocal.get().set(count)
//
//  def increaseNodeCount(count: Long): Unit = _allNodesCountLocal.get().addAndGet(count)
//
//  def decreaseNodes(count: Long): Unit = _allNodesCountLocal.get().addAndGet(-count)
//
//  def relationCount: Long = _allRelationCountLocal.get().get()
//
//  def relationCount_=(count: Long): Unit = _allRelationCountLocal.get().set(count)
//
//  def increaseRelationCount(count: Long): Unit = _allRelationCountLocal.get().addAndGet(count)
//
//  def decreaseRelations(count: Long): Unit = _allRelationCountLocal.get().addAndGet(-count)
//
//  def getNodeLabelCountByName(labelName: String): Option[Long] = nodeStore.getLabelId(labelName).flatMap(_nodeCountByLabelLocal.get().get(_).map(_.get()))
//
//  def getNodeLabelCount(labelId: Int): Option[Long] = _nodeCountByLabelLocal.get().get(labelId).map(_.get())
//
//  def setNodeLabelCount(labelId: Int, count: Long): Unit =  {
//    _nodeCountByLabelLocal.get() += labelId -> new AtomicLong(count)
//  }
//
//  def increaseNodeLabelCount(labelId: Int, count: Long): Unit =  {
//    checkKeyAndIncrease(_nodeCountByLabelLocal.get(), labelId, count)
//  }
//
//  def decreaseNodeLabelCount(labelId: Int, count: Long): Unit = {
//    checkKeyAndIncrease(_nodeCountByLabelLocal.get(), labelId, -count)
//  }
//
//  def getRelationTypeCountByName(typeName: String): Option[Long] = {
//    relationshipStore.getRelationTypeId(typeName).flatMap(_relationCountByTypeLocal.get().get(_).map(_.get()))
//  }
//
//  def getRelationTypeCount(typeId: Int): Option[Long] = _relationCountByTypeLocal.get().get(typeId).map(_.get())
//
//  def setRelationTypeCount(typeId: Int, count: Long): Unit =  {
//    _relationCountByTypeLocal.get() += typeId -> new AtomicLong(count)
//  }
//
//  def checkKeyAndIncrease(map: TrieMap[Int, AtomicLong], key: Int, count: Long): Unit = {
//      map.put(key,new AtomicLong(map.getOrElse(key, new AtomicLong(0L)).addAndGet(count)) )
//  }
//
//  def increaseRelationTypeCount(typeId: Int, count: Long): Unit = {
//    checkKeyAndIncrease(_relationCountByTypeLocal.get(), typeId, count)
//  }
//
//  def decreaseRelationLabelCount(typeId: Int, count: Long): Unit =  {
//    checkKeyAndIncrease(_relationCountByTypeLocal.get(), typeId, -count)
//  }
//
//
//  def getNodePropCountByPropId(propertyId: Int): Option[Long] = _nodePropCountByIdLocal.get().get(propertyId).map(_.get())
//
//  def getNodePropCountByPropName(propName: String): Option[Long] =
//    nodeStore.getPropertyKeyId(propName).flatMap(_nodePropCountByIdLocal.get().get(_).map(_.get()))
//
//  def setNodePropCountById(propertyId: Int, count: Long): Unit ={
//    _nodePropCountByIdLocal.get() += propertyId -> new AtomicLong(count)
//  }
//
//  def increaseNodePropCountById(propertyId: Int, count: Long): Unit ={
//    checkKeyAndIncrease(_nodePropCountByIdLocal.get(), propertyId, count)
//  }
//
//  def decreaseNodePropCountById(propertyId: Int, count: Long): Unit ={
//    checkKeyAndIncrease(_nodePropCountByIdLocal.get(), propertyId, -count)
//  }
//
//
//  def getRelPropCountByPropId(propertyId: Int): Option[Long] = _relPropCountByIdLocal.get().get(propertyId).map(_.get())
//
//  def getRelPropCountByPropName(propName: String): Option[Long] =
//    relationshipStore.getPropertyKeyId(propName).flatMap(_relPropCountByIdLocal.get().get(_).map(_.get()))
//
//  def setRelPropCountById(propertyId: Int, count: Long): Unit = {
//    _relPropCountByIdLocal.get() += propertyId -> new AtomicLong(count)
//  }
//
//  def increaseRelPropCountById(propertyId: Int, count: Long): Unit = {
//    checkKeyAndIncrease(_relPropCountByIdLocal.get(), propertyId, count)
//  }
//
//  def decreaseRelPropCountById(propertyId: Int, count: Long): Unit = {
//    checkKeyAndIncrease(_relPropCountByIdLocal.get(), propertyId, -count)
//  }
//
//
//  def getIndexPropertyCount(indexId: Int): Option[Long] = _propertyCountByIndexLocal.get().get(indexId).map(_.get())
//
//  def setIndexPropertyCount(indexId: Int, count: Long): Unit =  {
//    _propertyCountByIndexLocal.get() += indexId -> new AtomicLong(count)
//  }
//
//  def increaseIndexPropertyCount(indexId: Int, count: Long): Unit =  {
//    checkKeyAndIncrease(_propertyCountByIndexLocal.get(), indexId, count)
//  }
//
//  def decreaseIndexPropertyCount(indexId: Int, count: Long): Unit =  {
//    checkKeyAndIncrease(_propertyCountByIndexLocal.get(), indexId, -count)
//  }
//
//  def close(): Unit = db.close()
//
//  def mergeMap(currentMap: TrieMap[Int, AtomicLong], originalMap:TrieMap[Int, AtomicLong], localMap:TrieMap[Int, AtomicLong]): Unit = this.synchronized {
//    localMap.keys.map(key=>{
//      (key, localMap.get(key).get.get()-originalMap.getOrElse(key, new AtomicLong(0L)).get())
//    }).map(kv => {
//      if(currentMap.keySet.contains(kv._1)){
//        currentMap.get(kv._1).get.addAndGet(kv._2)
//      }else{
//
//        currentMap.put(kv._1, new AtomicLong(kv._2))
//      }
//    })
//  }
//
//  def mergeAtomicLong(count: AtomicLong, originalCount: Long, localCount: AtomicLong): Unit = this.synchronized {
//    count.addAndGet(localCount.get()-originalCount)
//  }
//
//  class StatisticsTransaction extends InternalTransaction with Logging{
//
//    override def close(): Unit = active=false
//    _nodeCountByLabelLocal.set(_nodeCountByLabel.clone())
//    _relationCountByTypeLocal.set(_relationCountByType.clone())
//    _propertyCountByIndexLocal.set(_propertyCountByIndex.clone())
//    _nodePropCountByIdLocal.set(_nodePropCountById.clone())
//    _relPropCountByIdLocal.set(_relPropCountById.clone())
//    _allNodesCountLocal.set(new AtomicLong(_allNodesCount.get()))
//    _allRelationCountLocal.set(new AtomicLong(_allRelationCount.get()))
//    _allBlobCountLocal.set(new AtomicLong(_allRelationCount.get()))
//
//    private var active: Boolean = true
//    private val originalNodeCounts: TrieMap[Int, AtomicLong] = _nodeCountByLabelLocal.get().clone()
//    private val originalRelationCounts: TrieMap[Int, AtomicLong] = _relationCountByTypeLocal.get().clone()
//    private val originalPropCounts: TrieMap[Int, AtomicLong] = _propertyCountByIndexLocal.get().clone()
//    private val originalNodePropCounts: TrieMap[Int, AtomicLong] = _nodePropCountByIdLocal.get().clone()
//    private val originalRelPropCounts: TrieMap[Int, AtomicLong] = _relPropCountByIdLocal.get().clone()
//    private val originalNodeCount: Long = _allNodesCountLocal.get().get()
//    private val originalRelationCount: Long = _allRelationCountLocal.get().get()
//    private val originalBlobCount: Long = _allBlobCountLocal.get().get()
//
//    override def commit(): Unit = this.synchronized {
//      active = false
//      mergeMap(_nodeCountByLabel, originalNodeCounts, _nodeCountByLabelLocal.get())
//      mergeMap(_relationCountByType, originalRelationCounts, _relationCountByTypeLocal.get())
//      mergeMap(_propertyCountByIndex, originalPropCounts, _propertyCountByIndexLocal.get())
//      mergeMap(_nodePropCountById, originalNodePropCounts, _nodePropCountByIdLocal.get())
//      mergeMap(_relPropCountById, originalRelPropCounts, _relPropCountByIdLocal.get())
//
//      mergeAtomicLong(_allNodesCount, originalNodeCount, _allNodesCountLocal.get())
//      mergeAtomicLong(_allRelationCount, originalRelationCount, _allRelationCountLocal.get())
//      mergeAtomicLong(_allBlobCount, originalBlobCount, _allBlobCountLocal.get())
//    }
//    override def rollback(): Unit = active = false
//  }
//
//  def newTransaction(): StatisticsTransaction = {
//    logger.debug(s"StatisticsTransaction ${Thread.currentThread().getId}")
//    new StatisticsTransaction()
//  }
//
//}
