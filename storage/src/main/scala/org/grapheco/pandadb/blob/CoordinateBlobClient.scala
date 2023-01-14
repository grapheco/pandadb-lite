package org.grapheco.pandadb.blob

import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.store.meta.TypeManager.{NodeId, PropertyId}

import java.io.InputStream

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 15:39 2023/1/14
 * @Modified By:
 */
trait CoordinateBlobClient {

  /*
  * 1. _getSBlobMetaMap
  * 2. iterator[(offset, length)] = map.keys().filter(key.startWith(property-id)).map(_ => map(_))
  * 3. iterator.map(_getBlobByOffsetAndLength)
  * */
  def getBlob(nodeId: NodeId, propertyId: PropertyId): Iterator[Blob]

  def getBlob(nodeId: NodeId, propertyId: PropertyId, serialNum: Int): Blob

  /*
    * 1. Get the corresponding BlobServer Client
    * 2. Get the *stream* of SBlob, according to the nodeId
    * 3. Decode the metamap from the stream
    * */
  protected def _getSBlobMetaMap(is: InputStream): Map[String, Array[Int]]

  //  Warning: Caution the reader index of the inputstream.
  protected def _getBlobByOffsetAndLength(offset: Int, length: Int, is: InputStream): Blob

}
