package org.grapheco.pandadb.graph

import org.grapheco.lynx.cypherplus.LynxBlob
import org.grapheco.lynx.cypherplus.blob.BlobId
import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.composite.LynxList
import org.grapheco.lynx.types.property.LynxInteger
import org.grapheco.lynx.types.structural.{LynxId, LynxPropertyKey, LynxRelationship, LynxRelationshipType}
import org.grapheco.pandadb.blob.SBlobPointer
import org.grapheco.pandadb.store.blob.{BlobStoreAPI, BlobStoreTransactionAPI}
import org.grapheco.pandadb.store.relationship.RelationStoreSPI

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 17:28 2022/3/31
 * @Modified By:
 */
case class LynxRelationshipId(value: Long) extends LynxId {
  override def toLynxInteger: LynxInteger = LynxInteger(value)
}

case class PandaRelationship(_id: Long, startId: Long, endId: Long, relationType: Option[LynxRelationshipType],
                             props: Seq[(String, LynxValue)]) extends LynxRelationship {
  lazy val properties = props.toMap
  override val id: LynxId = LynxRelationshipId(_id)
  override val startNodeId: LynxId = LynxNodeId(startId)
  override val endNodeId: LynxId = LynxNodeId(endId)

  override def property(propertyKey: LynxPropertyKey): Option[LynxValue] = properties.get(propertyKey.value)

  override def keys: Seq[LynxPropertyKey] = props.map(pair => LynxPropertyKey(pair._1))
}

case class LazyPandaRelationship(_id: Long, startId: Long, endId: Long, relationType: Option[LynxRelationshipType],
                              relationStore: RelationStoreSPI, blobStore: BlobStoreTransactionAPI) extends LynxRelationship {
  lazy val properties = relationStore.getRelationById(_id).get.properties
    .map(kv=>{
      val value = kv._2 match {
        case sBlobPointer: SBlobPointer =>
          LynxList(blobStore.getBlob(_id, kv._1.toString).map(LynxBlob).toList)
        case blobId: BlobId =>
          LynxBlob(blobStore.getBlob(_id, blobId))
        case blobIds: Array[BlobId] =>
          LynxList(blobStore.getBlobs(_id, blobIds.toIterator).map(LynxBlob).toList)
        case _ => kv._2
      }
      (relationStore.getPropertyKeyName(kv._1).get,value)
    })
  override val id: LynxId = LynxRelationshipId(_id)
  override val startNodeId: LynxId = LynxNodeId(startId)
  override val endNodeId: LynxId = LynxNodeId(endId)

  override def property(propertyKey: LynxPropertyKey): Option[LynxValue] = properties.get(propertyKey.value).map(LynxValue(_))

  override def keys: Seq[LynxPropertyKey] = properties.keys.toSeq.map(LynxPropertyKey(_))

  override def toString: String = s"relId:${_id},startNodeId:${startId},endId:${endId},properties:${properties}"
}
