package org.grapheco.pandadb.store.relationship

import org.grapheco.lynx.cypherplus.blob.BlobId
import org.grapheco.lynx.cypherplus.{Blob, BlobWithId}
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.blob.{BlobPointer, BlobPointerFactory, MinioClientFactory}
import org.grapheco.pandadb.store.meta.{DBNameMap, IdGenerator, PropertyNameStore, RelationshipTypeNameStore}
import org.grapheco.pandadb.store.storage.{KeyValueDB, RocksDBStorage}

import scala.collection.immutable.Map
import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer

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
                           metaDB: KeyValueDB) extends RelationStoreSPI {

  private val relationDB = RocksDBStorage.getDB(relationDBPath, rocksdbConfigPath = relationConfigPath)
  private val relationStore = new RelationshipPropertyStore(relationDB)
  private val inRelationDB = RocksDBStorage.getDB(inRelationDBPath, rocksdbConfigPath = inRelationConfigPath)
  private val inRelationStore = new RelationshipDirectionStore(inRelationDB, RelationDirection.IN)
  private val outRelationDB = RocksDBStorage.getDB(outRelationDBPath, rocksdbConfigPath = outRelationConfigPath)
  private val outRelationStore = new RelationshipDirectionStore(outRelationDB, RelationDirection.OUT)
  private val relationLabelDB = RocksDBStorage.getDB(relationLabelDBPath, rocksdbConfigPath = relationLabelConfigPath)
  private val relationLabelStore = new RelationshipLabelIndex(relationLabelDB)
  private val relationTypeNameStore = new RelationshipTypeNameStore(metaDB)
  private val propertyName = new PropertyNameStore(metaDB)
  private val relationIdGenerator = new IdGenerator(relationDB, 200)
  lazy private val blobStore = MinioClientFactory.getMinioBlobValueManager()

  val NONE_TYPE_ID: Int = 0

  def this(dbPath: String, rocksdbCfgPath: String = "default", metaDB: KeyValueDB) {
    this(s"${dbPath}/${DBNameMap.relationDB}", rocksdbCfgPath,
      s"${dbPath}/${DBNameMap.inRelationDB}", rocksdbCfgPath,
      s"${dbPath}/${DBNameMap.outRelationDB}", rocksdbCfgPath,
      s"${dbPath}/${DBNameMap.relationLabelDB}", rocksdbCfgPath,
      metaDB)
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

  override def getRelationById(relId: Long): Option[StoredRelationshipWithProperty] = relationStore.get(relId)

  override def getRelationIdsByRelationType(relationTypeId: Int): Iterator[Long] =
    relationLabelStore.getRelations(relationTypeId)

  override def relationSetProperty(relationId: Long, propertyKeyId: Int, propertyValue: Any): Unit = {
    relationStore.get(relationId).foreach {
      rel =>
        propertyValue match {
          case blobWithId: BlobWithId =>
            if (blobStore.isEmpty) throw new Exception("please configure minio params in pandadb.conf!")
            val blobPointer = BlobPointerFactory.fromBlob(blobWithId)
            blobStore.get.putBlob(blobWithId.id, blobWithId)
            relationStore.set(rel.id, rel.from, rel.to, rel.typeId, rel.properties ++ Map(propertyKeyId -> blobPointer))
          case blobImpl: Blob =>
            if (blobStore.isEmpty) throw new Exception("please configure minio params in pandadb.conf!")
            val blobWithId = Blob.setId(blobImpl, BlobId.fromPlainId(PandaInstanceContext.blobIdGenerator.nextId))
            val blobPointer = BlobPointerFactory.fromBlob(blobWithId)
            blobStore.get.putBlob(blobWithId.id, blobWithId)
            relationStore.set(rel.id, rel.from, rel.to, rel.typeId, rel.properties ++ Map(propertyKeyId -> blobPointer))
          case blobWithIdArr: Array[BlobWithId] => {
            if (blobStore.isEmpty) throw new Exception("please configure minio params in pandadb.conf!")
            val blobPointerArr: ArrayBuffer[BlobPointer] = ArrayBuffer[BlobPointer]()
            blobWithIdArr.foreach(x => blobPointerArr += BlobPointerFactory.fromBlob(x))
            blobStore.get.putBlobs(blobWithIdArr.toIterator.map(v => (v.id, v)))
            relationStore.set(rel.id, rel.from, rel.to, rel.typeId, rel.properties ++ Map(propertyKeyId -> blobPointerArr.toArray))
          }
          case blobImplArr: Array[Blob] => {
            if (blobStore.isEmpty) throw new Exception("please configure minio params in pandadb.conf!")
            val blobPointerArr: ArrayBuffer[BlobPointer] = ArrayBuffer[BlobPointer]()
            val blobWithIdArr: ArrayBuffer[BlobWithId] = ArrayBuffer[BlobWithId]()
            blobImplArr.foreach { x =>
              val blobWithId = Blob.setId(x, BlobId.fromPlainId(PandaInstanceContext.blobIdGenerator.nextId))
              blobWithIdArr += blobWithId
              blobPointerArr += BlobPointerFactory.fromBlob(blobWithId)
            }
            blobStore.get.putBlobs(blobWithIdArr.toIterator.map(v => (v.id, v)))
            relationStore.set(rel.id, rel.from, rel.to, rel.typeId, rel.properties ++ Map(propertyKeyId -> blobPointerArr.toArray))
          }
          case _ => relationStore.set(rel.id, rel.from, rel.to, rel.typeId, rel.properties ++ Map(propertyKeyId -> propertyValue))
        }
    }
  }

  override def relationRemoveProperty(relationId: Long, propertyKeyId: Int): Any = {
    relationStore.get(relationId).foreach {
      rel =>
        val propertyValue = rel.properties.get(propertyKeyId).get
        propertyValue match {
          case blobPointer: BlobPointer => blobStore.get.rmBlob(blobPointer.id)
          case blobPointerArr: Array[BlobPointer] => blobStore.get.rmBlobs(blobPointerArr.map(v => v.id).toIterator)
        }
        relationStore.set(rel.id, rel.from, rel.to, rel.typeId, rel.properties - propertyKeyId)
    }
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

  override def addRelation(relation: StoredRelationshipWithProperty): Unit = {
    relationStore.set(relation)
    inRelationStore.set(relation)
    outRelationStore.set(relation)
    relationLabelStore.set(relation.typeId, relation.id)
  }

  override def addRelation(relationshipId: Long, fromId: Long, toId: Long, typeId: Int, props: Map[Int, Any]): Unit = {
    val propsWithoutBlob: Map[Int, Any] = props.map {
      case (key, value) =>
        value match {
          case blobWithId: BlobWithId =>
            if (blobStore.isEmpty) throw new Exception("please configure minio params in pandadb.conf!")
            val blobPointer = BlobPointerFactory.fromBlob(blobWithId)
            blobStore.get.putBlob(blobWithId.id, blobWithId)
            (key, blobPointer)
          case blobImpl: Blob =>
            if (blobStore.isEmpty) throw new Exception("please configure minio params in pandadb.conf!")
            val blobWithId = Blob.setId(blobImpl, BlobId.fromPlainId(PandaInstanceContext.blobIdGenerator.nextId))
            val blobPointer = BlobPointerFactory.fromBlob(blobWithId)
            blobStore.get.putBlob(blobWithId.id, blobWithId)
            (key, blobPointer)
          case blobWithIdArr: Array[BlobWithId] => {
            if (blobStore.isEmpty) throw new Exception("please configure minio params in pandadb.conf!")
            val blobPointerArr: ArrayBuffer[BlobPointer] = ArrayBuffer[BlobPointer]()
            blobWithIdArr.foreach(x => blobPointerArr += BlobPointerFactory.fromBlob(x))
            blobStore.get.putBlobs(blobWithIdArr.toIterator.map(v => (v.id, v)))
            (key, blobPointerArr.toArray)
          }
          case blobImplArr: Array[Blob] => {
            if (blobStore.isEmpty) throw new Exception("please configure minio params in pandadb.conf!")
            val blobPointerArr: ArrayBuffer[BlobPointer] = ArrayBuffer[BlobPointer]()
            val blobWithIdArr: ArrayBuffer[BlobWithId] = ArrayBuffer[BlobWithId]()
            blobImplArr.foreach { x =>
              val blobWithId = Blob.setId(x, BlobId.fromPlainId(PandaInstanceContext.blobIdGenerator.nextId))
              blobWithIdArr += blobWithId
              blobPointerArr += BlobPointerFactory.fromBlob(blobWithId)
            }
            blobStore.get.putBlobs(blobWithIdArr.toIterator.map(v => (v.id, v)))
            (key, blobPointerArr.toArray)
          }
          case _ => (key, value)
        }
    }
    addRelation(new StoredRelationshipWithProperty(relationshipId, fromId, toId, typeId, propsWithoutBlob))
  }

  override def deleteRelation(id: Long): Unit = {
    relationStore.get(id).foreach {
      relation =>
        val properties = relation.properties
        if (properties.nonEmpty) {
          properties.keys.foreach { key =>
            properties(key) match {
              case blobPointer: BlobPointer => blobStore.get.rmBlob(blobPointer.id)
              case blobPointerArr: Array[BlobPointer] => blobStore.get.rmBlobs(blobPointerArr.map(_.id).toIterator)
              case _=>
            }
          }
        }
        relationStore.delete(id)
        inRelationStore.delete(relation)
        outRelationStore.delete(relation)
        relationLabelStore.delete(relation.typeId, relation.id)
    }
  }

  override def allRelations(withProperty: Boolean = false): Iterator[StoredRelationship] = {
    if (withProperty) relationStore.all()
    else inRelationStore.all()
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

  override def close(): Unit = {
    relationStore.close()
    inRelationStore.close()
    outRelationDB.close()
    metaDB.close()
    relationLabelStore.close()
  }

  override def newRelationId(): Long = {
    relationIdGenerator.nextId()
  }

  def getDBs(): mutable.Map[String, KeyValueDB] = mutable.Map("relationDB" -> relationDB, "inRelationDB" -> inRelationDB, "outRelationDB" -> outRelationDB, "relationTypeDB" -> relationLabelDB)

  override def relSetType(relId: Long, relationTypeId: Int): Array[Int] = {
    var addTypeCount = 0
    var res = Array[Int]()
    getRelationById(relId)
      .foreach { relation =>
        val oldTypeId = relation.typeId
        if (oldTypeId != relationTypeId) {
          relationLabelStore.delete(oldTypeId, relId)
          relationLabelStore.set(relationTypeId, relId)
          val relationship = new StoredRelationshipWithProperty(relId, relation.from, relation.to, relationTypeId, relation.properties)
          relationStore.set(relationship)
          inRelationStore.set(relationship)
          outRelationStore.set(relationship)
          inRelationStore.delete(relation)
          outRelationStore.delete(relation)
          addTypeCount += 1
          res = Array(oldTypeId, addTypeCount)
        }
      }
    res
  }

  override def relRemoveType(relId: Long, relationTypeId: Int): Int = {
    var decreaseTypeCount = 0
    getRelationById(relId).foreach { relation =>
      if (relationTypeId == relation.typeId) {
        relationLabelStore.delete(relationTypeId, relId)
        relationStore.delete(relId)
        inRelationStore.delete(relation)
        outRelationStore.delete(relation)
        decreaseTypeCount += 1
      }
    }
    decreaseTypeCount
  }
}

