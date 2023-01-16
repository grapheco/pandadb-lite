package org.grapheco.pandadb.blob

import com.typesafe.scalalogging.LazyLogging
import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.store.meta.TypeManager.{NodeId, PropertyId}

import java.text.SimpleDateFormat
import java.util
import java.util.Date
import java.util.concurrent.Executors
import scala.concurrent.{ExecutionContext, ExecutionContextExecutorService}

object DispatchClient extends LazyLogging {

  private val blobValueManagerArr: Array[MinioBlobValueManager] = MinioClientFactory.getMinioBlobValueManagerArr()
  private val num: Int = blobValueManagerArr.size

  val coreNum = Runtime.getRuntime().availableProcessors()
  implicit lazy val ec: ExecutionContextExecutorService =
    ExecutionContext.fromExecutorService(Executors.newFixedThreadPool(8))

  private val VIRTUAL_COPIES = 524288

  private val virtualNodes: util.TreeMap[Long, String] = {
    val map = new util.TreeMap[Long, String]()
    blobValueManagerArr.foreach { physicalNode =>
      val address = ""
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

  def getBlobs(nodeOrRelationId: NodeId, propertyKeyId: PropertyId): Iterator[Blob] = ???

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
