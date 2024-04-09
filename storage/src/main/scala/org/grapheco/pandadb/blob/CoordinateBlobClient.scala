package org.grapheco.pandadb.blob

import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.store.meta.TypeManager.{NodeId, PropertyId}
import org.grapheco.lynx.cypherplus.blob.BlobId

import java.io.InputStream
import scala.collection.mutable

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 15:39 2023/1/14
 * @Modified By:
 */
trait CoordinateBlobClient {

  /**
   * 1.getServer
   * 2.save blob
   * @param nodeOrRelationId
   * @param blobs
   */
  def putBlobs(nodeOrRelationId: NodeId, blobs: mutable.Iterable[BlobWithId])

  /*
  * 1. _getSBlobMetaMap
  * 2. iterator[(offset, length)] = map.keys().filter(key.startWith(property-id)).map(_ => map(_))
  * 3. iterator.map(_getBlobByOffsetAndLength)
  * */
  def getBlob(nodeId: NodeId, propertyName: String): Iterator[Blob]

  def getBlob(nodeId: NodeId, propertyName: String, serialNum: Int): Blob

  def rmBlobs(nodeIdOrRelationId: NodeId, blobIds: Iterator[BlobId])

  /*
    * 1. Get the corresponding BlobServer Client
    * 2. Get the *stream* of SBlob, according to the nodeId
    * 3. Decode the metamap from the stream
    * */
  protected def _getSBlobMetaMap(is: InputStream): Map[String, (Long,Int)]

  //  Warning: Caution the reader index of the inputstream.
  protected def _getBlobByOffsetAndLength(offset: Long, length: Int, is: InputStream): Blob

  //locate oss device
  protected def getServer(nodeOrRelationId: NodeId): Int

}
