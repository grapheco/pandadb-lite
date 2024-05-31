package org.grapheco.pandadb.graph

import org.grapheco.lynx._
import org.grapheco.lynx.cypherplus.LynxBlob
import org.grapheco.lynx.cypherplus.blob.BlobId
import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.composite.LynxList
import org.grapheco.lynx.types.property.LynxInteger
import org.grapheco.lynx.types.structural.{LynxId, LynxNode, LynxNodeLabel, LynxPropertyKey}
import org.grapheco.pandadb.blob.SBlobPointer
import org.grapheco.pandadb.serializer.BaseSerializer
import org.grapheco.pandadb.store.blob.{BlobStoreAPI, BlobStoreTransactionAPI}
import org.grapheco.pandadb.store.node.{NodeStoreSPI, StoredNode, StoredNodeWithProperty}

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 17:27 2022/3/31
 * @Modified By:
 */
case class LynxNodeId(value: Long) extends LynxId {
  override def toLynxInteger: LynxInteger = LynxInteger(value)
}

case class PandaNode(longId: Long, labels: Seq[LynxNodeLabel], props: Seq[(String, LynxValue)]) extends LynxNode {
  lazy val properties: Map[String, LynxValue] = props.toMap
  override val id: LynxId = LynxNodeId(longId)
  def property(name: String): Option[LynxValue] = properties.get(name)

  override def toString: String = s"{<id>:${id.value}, labels:[${labels.mkString(",")}], properties:{${properties.map(kv=>kv._1+": "+kv._2.value.toString).mkString(",")}}"

  override def keys: Seq[LynxPropertyKey] = props.map(pair => LynxPropertyKey(pair._1))

  override def property(propertyKey: LynxPropertyKey): Option[LynxValue] = properties.get(propertyKey.value)
}

object PandaNode{

  def getNodeByStoreNode(storeNode: StoredNode, nodeStore: NodeStoreSPI, blobStore: BlobStoreTransactionAPI): PandaNode ={
    val nodeId = storeNode.id
    val nodeLabels = nodeStore.getNodeLabelsById(nodeId).map(f => LynxNodeLabel(nodeStore.getLabelName(f).get)).toSeq
    val properties: Seq[(String, LynxValue)] = storeNode.props.toSeq.map(kv => {
      val key = nodeStore.getPropertyKeyName(kv._1).getOrElse("unknown")
      lazy val value: LynxValue = {
        val v = BaseSerializer.decodeAny(kv._2)
        v match {
          case sBlobPointer: SBlobPointer =>
            LynxList(blobStore.getBlob(nodeId, kv._1.toString).map(LynxBlob).toList)
          case blobId: BlobId =>
            LynxBlob(blobStore.getBlob(nodeId, blobId))
          case blobIds: Array[BlobId] =>
            LynxList(blobStore.getBlobs(nodeId, blobIds.toIterator).map(LynxBlob).toList)
          case _ => LynxValue(value)
        }
      }
      (key, value)
    })
    PandaNode(longId = nodeId, labels = nodeLabels, props = properties)
  }
}

case class LazyPandaNode(longId: Long, nodeStoreSPI: NodeStoreSPI=null, blobStore: BlobStoreTransactionAPI=null) extends LynxNode {
  lazy val nodeValue: PandaNode = transfer(nodeStoreSPI)
  override val id: LynxId = LynxNodeId(longId)

  override def labels: Seq[LynxNodeLabel] = {
    lazy val labelSeq = nodeStoreSPI.getNodeLabelsById(longId).map(f=>LynxNodeLabel(nodeStoreSPI.getLabelName(f).get)).toSeq
    labelSeq
  }

  def property(name: String): Option[LynxValue] = nodeValue.properties.get(name)

  def transfer(nodeStore: NodeStoreSPI): PandaNode = {
    val node = nodeStore.getNodeById(longId).get
    PandaNode(node.id,
      node.labelIds.map((id: Int) => LynxNodeLabel(nodeStore.getLabelName(id).get)).toSeq,
      node.props.toSeq.map(kv => {
        val key = nodeStore.getPropertyKeyName(kv._1).getOrElse("unknown")
        lazy val value: LynxValue = {
          val v = BaseSerializer.decodeAny(kv._2)
          v match {
            case sBlobPointer: SBlobPointer =>
              LynxList(blobStore.getBlob(node.id, kv._1.toString).map(LynxBlob).toList)
            case blobId: BlobId =>
              LynxBlob(blobStore.getBlob(node.id, blobId))
            case blobIds: Array[BlobId] =>
              LynxList(blobStore.getBlobs(node.id, blobIds.toIterator).map(LynxBlob).toList)
            case _ => LynxValue(v)
          }
        }
        (key, value)
      })
    )
  }

  override def keys: Seq[LynxPropertyKey] = nodeValue.props.map(pair => LynxPropertyKey(pair._1))

  override def property(propertyKey: LynxPropertyKey): Option[LynxValue] = nodeValue.properties.get(propertyKey.value)
}
