package org.grapheco.pandadb.blob

import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.store.meta.TypeManager.{NodeId, PropertyId, RelationshipId}

import java.util.concurrent.CompletableFuture
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.Future

object DispatchClient {
  val blobValueManagerArr: Array[BlobValueManager] = MinioClientFactory.getMinioBlobValueManagerArr()
  val esClientAPI: BlobESClientAPI = new BlobESClientAPI(PandaInstanceContext.getBlobESHostName(), PandaInstanceContext.getBlobESPort())
  val num: Int = blobValueManagerArr.length

  def putBlobs(nodeOrRelationId: NodeId, blobs: Iterator[(BlobId, Blob)]): Boolean = {

    blobValueManagerArr(getPosIndex(nodeOrRelationId)).putBlobs(blobs)

  }

  def getBlobs(nodeOrRelationId: NodeId, propertyKeyId: Int): Iterator[Blob] = {
    CompletableFuture
      .supplyAsync(() =>
        esClientAPI.getBlobIds(nodeOrRelationId, propertyKeyId))
      .thenCompose(blobIds =>
        CompletableFuture.supplyAsync(() => blobValueManagerArr(getPosIndex(nodeOrRelationId)).getBlobs(blobIds.iterator)))
      .get()
  }

  def rmBlobs(nodeOrRelationId: NodeId, propertyKeyId: PropertyId): CompletableFuture[Boolean] = {
    CompletableFuture
      .supplyAsync(() => esClientAPI.getBlobIds(nodeOrRelationId, propertyKeyId))
      .thenCompose(blobIds => CompletableFuture.supplyAsync(() => blobValueManagerArr(getPosIndex(nodeOrRelationId)).rmBlobs(blobIds.iterator)))
  }

  /**
   *
   * @param iterator
   * @return
   */
  def rmBlobs(iterator: Iterator[(NodeId, PropertyId)]): CompletableFuture[Void] = {
    CompletableFuture
      .supplyAsync(() => esClientAPI.getBlobIdsByIds(iterator))
      .thenCompose(iterator => CompletableFuture.runAsync(() => iterator.foreach(v => blobValueManagerArr(getPosIndex(v._1)).rmBlobs(v._2.iterator))))
  }

  def getPosIndex(nodeOrRelationId: Long): Int = (nodeOrRelationId % num).toInt
}
