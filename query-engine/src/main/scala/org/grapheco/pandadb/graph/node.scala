package org.grapheco.pandadb.graph

import org.grapheco.lynx._
import org.grapheco.lynx.cypherplus.LynxBlob
import org.grapheco.lynx.cypherplus.blob.BlobId
import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.composite.LynxList
import org.grapheco.lynx.types.property.LynxInteger
import org.grapheco.lynx.types.structural.{LynxId, LynxNode, LynxNodeLabel, LynxPropertyKey}
import org.grapheco.pandadb.blob.SBlobPointer
import org.grapheco.pandadb.store.blob.BlobStoreAPI
import org.grapheco.pandadb.store.node.NodeStoreSPI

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

case class LazyPandaNode(longId: Long, nodeStoreSPI: NodeStoreSPI, blobStore: BlobStoreAPI) extends LynxNode {
  lazy val nodeValue: PandaNode = transfer(nodeStoreSPI)
  override val id: LynxId = LynxNodeId(longId)

  override def labels: Seq[LynxNodeLabel] = nodeStoreSPI.getNodeLabelsById(longId).map(f=>LynxNodeLabel(nodeStoreSPI.getLabelName(f).get)).toSeq

  def property(name: String): Option[LynxValue] = nodeValue.properties.get(name)

  def transfer(nodeStore: NodeStoreSPI): PandaNode = {
    val node = nodeStore.getNodeById(longId).get
    PandaNode(node.id,
      node.labelIds.map((id: Int) => LynxNodeLabel(nodeStore.getLabelName(id).get)).toSeq,
      node.properties.toSeq.map{
        case (keyId, value) => value match {
          case sBlobPointer: SBlobPointer =>
            (nodeStore.getPropertyKeyName(keyId).getOrElse("unknown"), LynxList(blobStore.getBlob(node.id, keyId.toString).map(LynxBlob).toList))
          case blobId: BlobId =>
            (nodeStore.getPropertyKeyName(keyId).getOrElse("unknown"), LynxBlob(blobStore.getBlob(node.id, blobId)))
          case blobIds: Array[BlobId] =>
            (nodeStore.getPropertyKeyName(keyId).getOrElse("unknown"), LynxList(blobStore.getBlobs(node.id, blobIds.toIterator).map(LynxBlob).toList))
          case _ => (nodeStore.getPropertyKeyName(keyId).getOrElse("unknown"), LynxValue(value))
        }
      }
    )
  }

  override def keys: Seq[LynxPropertyKey] = nodeValue.props.map(pair => LynxPropertyKey(pair._1))

  override def property(propertyKey: LynxPropertyKey): Option[LynxValue] = nodeValue.properties.get(propertyKey.value)
}
