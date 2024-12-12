package org.grapheco.pandadb.store.relationship

import org.grapheco.pandadb.store.meta.TypeManager.{NodeId, TypeId}
import org.grapheco.pandadb.store.meta.{DBNameMap, PropertyNameStore, RelationshipTypeNameStore}
import org.grapheco.pandadb.store.storage.{KeyValueDB, RocksDBConfigBuilder, RocksDBStorageFactory, RocksDBStorageTX}
import org.grapheco.pandadb.store.transaction.{InternalTransaction, InternalTransactionalStore, TransactionConfig}

import scala.collection.mutable

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 9:27 下午 2022/2/2
 * @Modified By:
 */
class RelationshipStoreAPI(relationDBPath: String, relationConfigPath: String,
                           inRelationDBPath: String, inRelationConfigPath: String,
                           outRelationDBPath: String, outRelationConfigPath: String,
                           relationLabelDBPath: String, relationLabelConfigPath: String,
                           metaDB: KeyValueDB) extends InternalTransactionalStore{

  def this(dbPath: String, rocksdbCfgPath: String = "default", metaDB: KeyValueDB) {
    this(s"${dbPath}/${DBNameMap.relationDB}", rocksdbCfgPath,
      s"${dbPath}/${DBNameMap.inRelationDB}", rocksdbCfgPath,
      s"${dbPath}/${DBNameMap.outRelationDB}", rocksdbCfgPath,
      s"${dbPath}/${DBNameMap.relationLabelDB}", rocksdbCfgPath,
      metaDB)
  }

  private val rocksDBConfigBuilder: RocksDBConfigBuilder = new RocksDBConfigBuilder(None)
  rocksDBConfigBuilder.tableConfig.setWholeKeyFiltering(false)
  rocksDBConfigBuilder.options.useFixedLengthPrefixExtractor(8)

  private val relationDB = RocksDBStorageFactory.getTXDB(relationDBPath, rocksDBConfigBuilder = rocksDBConfigBuilder)
  private val relationStore = new RelationshipPropertyStore(relationDB)
  private val inRelationDB = RocksDBStorageFactory.getTXDB(inRelationDBPath, rocksDBConfigBuilder = rocksDBConfigBuilder)
  private val inRelationStore = new RelationshipDirectionStore(inRelationDB, RelationDirection.IN)
  private val outRelationDB = RocksDBStorageFactory.getTXDB(outRelationDBPath, rocksDBConfigBuilder = rocksDBConfigBuilder)
  private val outRelationStore = new RelationshipDirectionStore(outRelationDB, RelationDirection.OUT)
  private val relationLabelDB = RocksDBStorageFactory.getTXDB(relationLabelDBPath, rocksDBConfigBuilder = rocksDBConfigBuilder)
  private val relationLabelStore = new RelationshipLabelIndex(relationLabelDB)

  private val relationshipTypeNameStore = new RelationshipTypeNameStore(metaDB)
  private val propertyNameStore = new PropertyNameStore(metaDB)

  def allRelationTypes(): Array[String] = relationshipTypeNameStore.mapString2Int.keys.toArray
  def allRelationTypeIds(): Array[Int] = relationshipTypeNameStore.mapInt2String.keys.toArray
  def getRelationTypeName(relationTypeId: Int): Option[String] = relationshipTypeNameStore.key(relationTypeId)
  def getRelationTypeId(relationTypeName: String): Option[Int] = relationshipTypeNameStore.id(relationTypeName)
  def addRelationType(relationTypeName: String): Int = relationshipTypeNameStore.getOrAddId(relationTypeName)

  def allPropertyKeys(): Array[String] = propertyNameStore.mapString2Int.keys.toArray
  def allPropertyKeyIds(): Array[Int] = propertyNameStore.mapInt2String.keys.toArray
  def getPropertyKeyName(keyId: Int): Option[String] = propertyNameStore.key(keyId)
  def getPropertyKeyId(keyName: String): Option[Int] = propertyNameStore.id(keyName)
  def addPropertyKey(keyName: String): Int = propertyNameStore.getOrAddId(keyName)

  override def beginTransaction(transactionConfig: TransactionConfig): RelationshipStoreTX = {

    new RelationshipStoreTX(relationStore.beginTransaction(transactionConfig)
      , inRelationStore = inRelationStore.beginTransaction(transactionConfig)
      , outRelationStore = outRelationStore.beginTransaction(transactionConfig)
      , relationLabelStoreTX = relationLabelStore.beginTransaction(transactionConfig)
      , relationshipTypeNameStore, propertyNameStore)
  }

  override def close(): Unit = {
    relationStore.close()
    inRelationStore.close()
    outRelationStore.close()
    relationLabelStore.close()
    metaDB.close()
  }

  def getDBs: Map[String, RocksDBStorageTX] = Map("relationDB" -> relationDB, "inRelationDB" -> inRelationDB, "outRelationDB" -> outRelationDB, "relationTypeDB" -> relationLabelDB)

}

class RelationshipStoreTX(relationStoreTransaction: RelationshipPropertyTransaction
                          , inRelationStore: RelationshipDirectionTX
                         , outRelationStore: RelationshipDirectionTX
                          , relationLabelStoreTX: RelationshipLabelStoreTX
                         , relationTypeNameStore: RelationshipTypeNameStore
                         , propertyName: PropertyNameStore)
  extends InternalTransaction with RelationStoreSPI {

  override def commit(): Unit = {
    relationStoreTransaction.commit()
    inRelationStore.commit()
    outRelationStore.commit()
    relationLabelStoreTX.commit()
  }

  override def rollback(): Unit = {
    relationStoreTransaction.rollback()
    inRelationStore.rollback()
    outRelationStore.rollback()
    relationLabelStoreTX.rollback()
  }

  private val relationStore = relationStoreTransaction.relationshipPropertyTX
  private val relationIdGenerator = relationLabelStoreTX.relationIdGenerator
  private val relationLabelStore = relationLabelStoreTX.relationshipLabelIndexTX

  override def close(): Unit = {
    relationStoreTransaction.close()
    inRelationStore.close()
    outRelationStore.close()
    relationLabelStoreTX.close()
  }

  override def allRelationTypes(): Array[String] = relationTypeNameStore.mapString2Int.keys.toArray

  override def allRelationTypeIds(): Array[Int] = relationTypeNameStore.mapInt2String.keys.toArray

  override def relationCount: Long = relationStore.count

  override def getRelationTypeName(relationTypeId: Int): Option[String] = relationTypeNameStore.key(relationTypeId)

  override def getRelationTypeId(relationTypeName: String): Option[Int] = relationTypeNameStore.id(relationTypeName)

  override def addRelationType(relationTypeName: String): Int = relationTypeNameStore.getOrAddId(relationTypeName)

  override def allPropertyKeys(): Array[String] = propertyName.mapString2Int.keys.toArray

  override def allPropertyKeyIds(): Array[Int] = propertyName.mapInt2String.keys.toArray

  override def getPropertyKeyName(keyId: Int): Option[String] = propertyName.key(keyId)

  override def getPropertyKeyId(keyName: String): Option[Int] = propertyName.id(keyName)

  override def addPropertyKey(keyName: String): Int = propertyName.getOrAddId(keyName)

  override def getRelationById(relId: Long): Option[StoredRelationship] = relationStore.get(relId)

  override def getRelationTypeIdByID(relId: Long): Option[Int] = relationLabelStore.getTypeId(relId)

  override def getRelationTypeNameById(relId: Long): Option[String]  =
    relationLabelStore.getTypeId(relId).map(getRelationTypeNameById(_)).get

  override def getRelationIdsByRelationType(relationTypeId: Int): Iterator[Long] =
    relationStore.getRelIdByTypeId(relationTypeId)

  override def getRelationsByRelationType(relationTypeId: Int): Iterator[StoredRelationship] =
    relationStore.getByTypeId(relationTypeId)

  override def relationSetProperty(relationId: Long, propertyKeyId: Int, propertyValue: Any): Unit = {
    val typeId = relationLabelStore.getTypeId(relationId)
    relationStore.set(relationId, typeId.get, propertyKeyId, propertyValue)
  }

  override def relationRemoveProperty(relationId: Long, propertyKeyId: Int): Unit = {
    val typeId = relationLabelStore.getTypeId(relationId)
    relationStore.delete(relationId, propertyKeyId, typeId.get)
  }

  override def relationRemoveAllProperties(relationId: Long): Unit = {//
    val typeId = relationLabelStore.getTypeId(relationId)
    relationStore.deleteProperties(relationId, typeId.get)
  }

  override def findToNodeIds(fromNodeId: Long): Iterator[Long] = outRelationStore.getNodeIds(fromNodeId)

  override def findToNodeIds(fromNodeId: Long, relationType: Int): Iterator[Long] =
    outRelationStore.getNodeIds(fromNodeId, relationType)

  override def findFromNodeIds(toNodeId: Long): Iterator[Long] = inRelationStore.getNodeIds(toNodeId)

  override def findFromNodeIds(toNodeId: Long, relationType: Int): Iterator[Long] =
    inRelationStore.getNodeIds(toNodeId, relationType)

  override def addRelation(relation: StoredRelationship): Unit = {
    relationStore.set(relation)
    inRelationStore.set(relation)
    outRelationStore.set(relation)
    relationLabelStore.set(relation.typeId, relation.id)
  }

  def addRelation(relations: Seq[StoredRelationship]): Unit = {
    relationStore.set(relations)
    inRelationStore.set(relations.map(rel => (rel.from, rel.typeId, rel.to, rel.id)))
    outRelationStore.set(relations.map(rel => (rel.from, rel.typeId, rel.to, rel.id)))
    relationLabelStore.set(relations.map(rel => (rel.typeId, rel.id)))
  }

  override def addRelation(relationshipId: Long, fromId: Long, toId: Long, typeId: Int, props: Map[Int, Any]): Unit = ???

  override def deleteRelation(id: Long): Unit = {

    val typeId = relationLabelStore.getTypeId(id)
    if(typeId.nonEmpty){
      relationLabelStore.delete(id)
      val relFT = relationStore.getRelationWithoutProperty(id, typeId.get)
      relationStore.delete(id, typeId.get)
      if(relFT.nonEmpty){
        inRelationStore.delete(relFT.get._1, typeId.get, relFT.get._2)
        outRelationStore.delete(relFT.get._1, typeId.get, relFT.get._2)
      }
    }
  }

  def deleteRelation(id: Long, typeId: Int): Unit = {
    relationLabelStore.delete(id)
    relationStore.delete(id, typeId)
    val relFT = relationStore.getRelationWithoutProperty(id, typeId)
    if (relFT.nonEmpty) {
      inRelationStore.delete(relFT.get._1, typeId, relFT.get._2)
      outRelationStore.delete(relFT.get._1, typeId, relFT.get._2)
    }
  }

  override def deleteRelations(idSeq: Seq[Long]): Unit = {
    val idTypes: Seq[(NodeId, TypeId)] = idSeq.map(id => (id, relationLabelStore.getTypeId(id).get))
    val relFTs: Seq[(NodeId, TypeId, NodeId)] = idTypes.map(idType => (relationStore.getRelationWithoutProperty(idType._1, idType._2).get, idType._2))
      .map(rel=>(rel._1._1, rel._2, rel._1._2))
    relationLabelStore.delete(idSeq)
    relationStore.delete(idTypes)
    inRelationStore.delete(relFTs)
    outRelationStore.delete(relFTs)
  }

  override def deleteRelationType(relationIds: Seq[Long]): Unit = relationLabelStore.delete(relationIds)

  override def deleteRelationByTypeId(typeId: TypeId): Unit = {
    relationStore.deleteRelationsByTypeId(typeId)
    inRelationStore.deleteRelationsByTypeId(typeId)
    outRelationStore.deleteRelationsByTypeId(typeId)
  }

  override def allRelations(withProperty: Boolean = false): Iterator[StoredRelationship] = {
    if (withProperty) relationStore.all()
    else inRelationStore.all()
  }

  override def findOutRelations(fromNodeId: Seq[Long]): Iterator[StoredRelationship] = {
    outRelationStore.getRelations(fromNodeId: _*)
  }

  override def findInRelations(toNodeId: Seq[Long]): Iterator[StoredRelationship] = {
    inRelationStore.getRelations(toNodeId: _*)
  }

  override def findOutRelationsWithType(keys: (Long, Int)*): Iterator[StoredRelationship] = {
    outRelationStore.getRelationsWithType(keys)
  }

  override def findInRelationsWithType(keys: (Long, Int)*): Iterator[StoredRelationship] = {
    inRelationStore.getRelationsWithType(keys)
  }

  override def findOutRelations(fromNodeId: Long, edgeType: Option[Int] = None): Iterator[StoredRelationship] =
    edgeType.map(outRelationStore.getRelations(fromNodeId, _))
      .getOrElse(outRelationStore.getRelations(fromNodeId))

  override def findInRelations(toNodeId: Long, edgeType: Option[Int] = None): Iterator[StoredRelationship] =
    edgeType.map(inRelationStore.getRelations(toNodeId, _))
      .getOrElse(inRelationStore.getRelations(toNodeId))

  override def findInRelationsBetween(toNodeId: Long, fromNodeId: Long, edgeType: Option[Int] = None): Iterator[StoredRelationship] = {
    edgeType.map(inRelationStore.getRelation(toNodeId, _, fromNodeId).toIterator)
      .getOrElse(inRelationStore.getRelations(toNodeId).filter(r => r.from == fromNodeId))
  }

  override def findOutRelationsBetween(fromNodeId: Long, toNodeId: Long, edgeType: Option[Int] = None): Iterator[StoredRelationship] = {
    edgeType.map(outRelationStore.getRelation(fromNodeId, _, toNodeId).toIterator)
      .getOrElse(outRelationStore.getRelations(fromNodeId).filter(r => r.to == toNodeId))
  }



  override def newRelationId(): Long = {
    relationIdGenerator.nextId()
  }

//  def getDBs(): mutable.Map[String, KeyValueDB] = mutable.Map("relationDB" -> relationDB, "inRelationDB" -> inRelationDB, "outRelationDB" -> outRelationDB, "relationTypeDB" -> relationLabelDB)

  override def relSetType(relId: Long, relationTypeId: Int): Unit = {

    val oldTypeId = relationLabelStore.getTypeId(relId).get
    relationLabelStore.delete(relId)
    relationLabelStore.set(relationTypeId, relId)
    val storedRelationship = relationStore.get(relId, oldTypeId).get
    val storedRelationshipNew = StoredRelationship(relId, storedRelationship.from, storedRelationship.to, relationTypeId, storedRelationship.props)
    relationStore.delete(relId, oldTypeId)
    relationStore.set(storedRelationshipNew)
    outRelationStore.delete(storedRelationship.from, oldTypeId, storedRelationship.to)
    inRelationStore.delete(storedRelationship.from, oldTypeId, storedRelationship.to)
    outRelationStore.set(storedRelationshipNew)
    inRelationStore.set(storedRelationshipNew)
  }

  //Delete a relationship
  override def relRemoveType(relId: Long, relationTypeId: Int): Unit = {
    val oldTypeId = relationLabelStore.getTypeId(relId).get
    if(oldTypeId==relationTypeId){
      deleteRelation(relId, oldTypeId)
    }
  }
}

