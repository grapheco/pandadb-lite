package org.grapheco.pandadb.blob

import com.typesafe.scalalogging.LazyLogging
import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.store.meta.TypeManager.{NodeId, PropertyId}

import java.io.File
import java.text.SimpleDateFormat
import java.util
import java.util.Date
import java.util.concurrent.{CompletableFuture, Executors}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration.Duration
import scala.concurrent.{Await, ExecutionContext, ExecutionContextExecutorService, Future}

object DispatchClient extends LazyLogging {

  private val blobValueManagerArr: Map[String, BlobValueManager] = MinioClientFactory.getMinioBlobValueManagerArr()
  val esClientAPI: BlobESClientAPI = new BlobESClientAPI(PandaInstanceContext.getBlobESHostName(), PandaInstanceContext.getBlobESPort())
  private val num: Int = blobValueManagerArr.size

  val coreNum = Runtime.getRuntime().availableProcessors()
  implicit lazy val ec: ExecutionContextExecutorService =
    ExecutionContext.fromExecutorService(Executors.newFixedThreadPool(8))

  private val VIRTUAL_COPIES = 524288

  private val virtualNodes: util.TreeMap[Long, String] = {
    val map = new util.TreeMap[Long, String]()
    blobValueManagerArr.foreach { physicalNode =>
      val address = physicalNode._1
      for (idx <- 0 until VIRTUAL_COPIES) {
        val hash = FNVHash(address + "&&VN" + idx)
        map.put(hash, address)
      }
    }
    map
  }

  def showCoreNum(): Unit = {
    logger.info(s"core num ${coreNum}")
  }

  def time: String = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date)

  def putBlobs(nodeOrRelationId: NodeId, blobs: Array[(PropertyId, Array[(BlobId, Blob)])]): Boolean = {
    esClientAPI.saveBlobIdsWithIds(nodeOrRelationId, blobs.map(blob => (blob._1, blob._2.map(x => x._1))))
    val taskArray: Array[Future[Boolean]] = blobs.map(blob => (esClientAPI.serializeId(nodeOrRelationId, blob._1), blob._2.toIterator)).map(blob => Future {
//      logger.info(s"blobs imported.docId:${blob._1} $time")
      blobValueManagerArr(getServer(blob._1)).putBlobs(blob._2)
    })
    taskArray.foreach(task => {
      Await.result(task, Duration.Inf)
    })
    true
  }

  def putBlobs(iterator: Array[(NodeId,Array[(PropertyId, Array[Blob])])]): Boolean = {
    val taskArray:Array[Future[Boolean]] = iterator.map(datasource => {
      val nodeOrRelationId = datasource._1
      val bigBlob = BigBlob(nodeOrRelationId, datasource._2)
      Future {
//        logger.info(s"blobs imported.nodeId:${nodeOrRelationId} $time")
        esClientAPI.saveNodeBlobInfo(bigBlob)
        blobValueManagerArr(getServerNew(nodeOrRelationId)).putBlob(bigBlob)
      }
    })
    taskArray.foreach(task => {
      Await.result(task, Duration.Inf)
    })
    true
  }

  def getBlobs(nodeOrRelationId: NodeId, propertyKeyId: Int): Iterator[Blob] = {
    CompletableFuture
      .supplyAsync(() =>
        esClientAPI.getBlobIds(nodeOrRelationId, propertyKeyId))
      .thenCompose(blobIds =>
        CompletableFuture.supplyAsync(() => blobValueManagerArr(getServer(esClientAPI.serializeId(nodeOrRelationId, propertyKeyId))).getBlobs(blobIds.iterator)))
      .get()
  }

//  def getBlobsNew(nodeOrRelationId:NodeId,propertyKeyId:PropertyId):Iterator[Blob] = {
//
//  }

  def rmBlobs(nodeOrRelationId: NodeId, propertyKeyId: PropertyId): CompletableFuture[Boolean] = {
    val result = CompletableFuture
      .supplyAsync(() => esClientAPI.getBlobIds(nodeOrRelationId, propertyKeyId))
      .thenCompose(blobIds => CompletableFuture.supplyAsync(() => blobValueManagerArr(getServer(esClientAPI.serializeId(nodeOrRelationId, propertyKeyId))).rmBlobs(blobIds.iterator)))
    esClientAPI.deleteBlobIds(nodeOrRelationId, propertyKeyId)
    result
  }

  /**
   *
   * @param iterator
   * @return
   */
  def rmBlobs(iterator: Iterator[(NodeId, PropertyId)]): CompletableFuture[Void] = {
    val result = CompletableFuture
      .supplyAsync(() => esClientAPI.getBlobIdsByIds(iterator))
      .thenCompose(iterator => CompletableFuture.runAsync(() => iterator.foreach(v => blobValueManagerArr(getServer(v._1)).rmBlobs(v._2.iterator))))
    esClientAPI.deleteBlobIdsWithIds(iterator)
    result
  }

  def getServer(docId: String): String = {
    val hash = FNVHash(docId)
    val tailMap = virtualNodes.tailMap(hash)
    val key = if (tailMap.isEmpty) virtualNodes.firstKey
    else tailMap.firstKey
    virtualNodes.get(key)
  }

  def getServerNew(nodeOrRelationId: NodeId): String = {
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
      val hash = FNVHash(nodeIp + "&&VN" + idx)
      virtualNodes.put(hash, nodeIp)
    }
  }

  def removePhysicalNode(nodeIp: String): Unit = {
    for (idx <- 0 until VIRTUAL_COPIES) {
      val hash = FNVHash(nodeIp + "&&VN" + idx)
      virtualNodes.remove(hash)
    }
  }
}
