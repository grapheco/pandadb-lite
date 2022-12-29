package org.grapheco.pandadb.blob

import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.store.meta.TypeManager.{NodeId, PropertyId, RelationshipId}

import java.util
import java.util.concurrent.CompletableFuture
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.Future

object DispatchClient {
  private val blobValueManagerArr: Map[String, BlobValueManager] = MinioClientFactory.getMinioBlobValueManagerArr()
  val esClientAPI: BlobESClientAPI = new BlobESClientAPI(PandaInstanceContext.getBlobESHostName(), PandaInstanceContext.getBlobESPort())
  private val num: Int = blobValueManagerArr.size

  private val VIRTUAL_COPIES = 1024

  private val virtualNodes: util.TreeMap[Long, String] = {
    val map = new util.TreeMap[Long, String]()
    blobValueManagerArr.foreach { physicalNode =>
      val address = physicalNode._1
      for (idx <- 0 until VIRTUAL_COPIES) {
        val hash = FNVHash(address + "#" + idx)
        map.put(hash, address)
      }
    }
    map
  }

  def putBlobs(nodeOrRelationId: NodeId, blobs: Iterator[(BlobId, Blob)]): Boolean = {

    blobValueManagerArr(getObjectPosition(nodeOrRelationId)).putBlobs(blobs)

  }

  def getBlobs(nodeOrRelationId: NodeId, propertyKeyId: Int): Iterator[Blob] = {
    CompletableFuture
      .supplyAsync(() =>
        esClientAPI.getBlobIds(nodeOrRelationId, propertyKeyId))
      .thenCompose(blobIds =>
        CompletableFuture.supplyAsync(() => blobValueManagerArr(getObjectPosition(nodeOrRelationId)).getBlobs(blobIds.iterator)))
      .get()
  }

  def rmBlobs(nodeOrRelationId: NodeId, propertyKeyId: PropertyId): CompletableFuture[Boolean] = {
    CompletableFuture
      .supplyAsync(() => esClientAPI.getBlobIds(nodeOrRelationId, propertyKeyId))
      .thenCompose(blobIds => CompletableFuture.supplyAsync(() => blobValueManagerArr(getObjectPosition(nodeOrRelationId)).rmBlobs(blobIds.iterator)))
  }

  /**
   *
   * @param iterator
   * @return
   */
  def rmBlobs(iterator: Iterator[(NodeId, PropertyId)]): CompletableFuture[Void] = {
    CompletableFuture
      .supplyAsync(() => esClientAPI.getBlobIdsByIds(iterator))
      .thenCompose(iterator => CompletableFuture.runAsync(() => iterator.foreach(v => blobValueManagerArr(getObjectPosition(v._1)).rmBlobs(v._2.iterator))))
  }

  def getObjectPosition(nodeOrRelationId: Long): String = {
    val hash = FNVHash(nodeOrRelationId.toString)
    val tailMap = virtualNodes.tailMap(hash)
    val key = if (tailMap.isEmpty) virtualNodes.firstKey
    else tailMap.firstKey
    virtualNodes.get(key)
  }

  // https://en.wikipedia.org/wiki/Fowler–Noll–Vo_hash_function
  private def FNVHash(key: String) = {
    val p = 16777619
    var hash = 2166136261L
    var idx = 0
    val num = key.length
    while ( {
      idx < num
    }) {
      hash = (hash ^ key.charAt(idx)) * p

      idx += 1
    }
    hash += hash << 13
    hash ^= hash >> 7
    hash += hash << 3
    hash ^= hash >> 17
    hash += hash << 5
    if (hash < 0) hash = Math.abs(hash)
    hash
  }

  def addPhysicalNode(nodeIp: String): Unit = {
    for (idx <- 0 until VIRTUAL_COPIES) {
      val hash = FNVHash(nodeIp + "#" + idx)
      virtualNodes.put(hash, nodeIp)
    }
  }

  def removePhysicalNode(nodeIp: String): Unit = {
    for (idx <- 0 until VIRTUAL_COPIES) {
      val hash = FNVHash(nodeIp + "#" + idx)
      virtualNodes.remove(hash)
    }
  }
}
