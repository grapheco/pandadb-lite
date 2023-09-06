package org.grapheco.pandadb.blob

import io.netty.buffer.{ByteBuf, PooledByteBufAllocator}
import org.apache.commons.io.IOUtils
import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.serializer.SBlobMetaDataSerializer
import org.grapheco.pandadb.store.meta.TypeManager.NodeId

import java.io.{ByteArrayInputStream, InputStream}
import scala.collection.mutable

/**
 * @Author: echeco
 * @Description: TODO
 * @Date: 2023/1/15 17:26
 * @Modified By:
 */
object MinioCoordinateBlobClient extends CoordinateBlobClient {

  private val blobValueManagerArr: Array[MinioBlobValueManager] = MinioClientFactory.getMinioBlobValueManagerArr()
  private val num: Int = blobValueManagerArr.size
  private val allocator: PooledByteBufAllocator = PooledByteBufAllocator.DEFAULT

  /**
   * 1.getServer
   * 2.save blob
   *
   * @param nodeOrRelationId
   * @param blobs
   */
   override def putBlobs(nodeOrRelationId: NodeId, blobs: mutable.Iterable[BlobWithId]) =
     blobValueManagerArr(getServer(nodeOrRelationId)).putBlobs(blobs.toIterator.map(item=>(item.blobId,item.blob)))

  def putSblobs(nodeOrRelationId: NodeId, stream: InputStream): Unit ={
    blobValueManagerArr(getServer(nodeOrRelationId)).putSblobs(nodeOrRelationId: NodeId, stream: InputStream)
  }

  /*
  * 1. _getSBlobMetaMap
  * 2. iterator[(offset, length)] = map.keys().filter(key.startWith(property-id)).map(_ => map(_))
  * 3. iterator.map(_getBlobByOffsetAndLength)
  * */
  override def getBlob(nodeId: NodeId, propertyName: String): Iterator[Blob] = {
    val response: InputStream = blobValueManagerArr(getServer(nodeId)).getStream(nodeId.toString)
    val is:ByteArrayInputStream = new ByteArrayInputStream(IOUtils.toByteArray(response))
    val sBlobMetaDataList: List[(String, (Long, Int))] = _getSBlobMetaMap(is).filter(_._1.startsWith(s"${propertyName}-")).toList.sortBy(_._2._1)
    val blobs: Iterator[Blob] = _getBlobsByOffsetAndLength(sBlobMetaDataList, is)
    response.close()
    is.close()
    blobs
  }

  override def getBlob(nodeId: NodeId, propertyName: String, serialNum: Int): Blob = {
    val response: InputStream = blobValueManagerArr(getServer(nodeId)).getStream(nodeId.toString)
    val is: ByteArrayInputStream = new ByteArrayInputStream(IOUtils.toByteArray(response))
    val blobs: Iterator[Blob] = _getSBlobMetaMap(is).filter(_._1.startsWith(s"${propertyName}-${serialNum}")).map {
      case (propName, (offset, length)) =>
        _getBlobByOffsetAndLength(offset, length, is)
    }.toIterator
    is.close()
    response.close()
    blobs.next()
  }

  def getBlob(nodeOrRelationId: NodeId,blobId: BlobId):Blob =
    blobValueManagerArr(getServer(nodeOrRelationId)).getBlob(blobId)

  def getBlobs(nodeOrRelationId:NodeId,blobIds:Iterator[BlobId]):Iterator[Blob] =
    blobValueManagerArr(getServer(nodeOrRelationId)).getBlobs(blobIds)

  override def rmBlobs(nodeIdOrRelationId: NodeId, blobIds: Iterator[BlobId]) =
    blobValueManagerArr(getServer(nodeIdOrRelationId)).rmBlobs(blobIds)

  /*
    * 1. Get the corresponding BlobServer Client
    * 2. Get the *stream* of SBlob, according to the nodeId
    * 3. Decode the metamap from the stream
    * */
  override protected def _getSBlobMetaMap(is: InputStream): Map[String, (Long, Int)] = {
    val metaDataLengthBytes: Array[Byte] = new Array[Byte](4)
    is.read(metaDataLengthBytes)
    val _bytebuf: ByteBuf = allocator.directBuffer()
    _bytebuf.writeBytes(metaDataLengthBytes)
    val metaDataLength: Int = _bytebuf.readInt()
    _bytebuf.release()
    val metaDataBytes: Array[Byte] = new Array[Byte](metaDataLength)
    is.read(metaDataBytes)
    SBlobMetaDataSerializer.decodeSBLOBMetaData(metaDataBytes)
  }

  //  Warning: Caution the reader index of the inputstream.
  override protected def _getBlobByOffsetAndLength(offset: Long, length: Int, is: InputStream): Blob = {
    is.skip(offset)
    val blobBytes: Array[Byte] = new Array[Byte](length)
    is.read(blobBytes)
    val blob = Blob.fromBytes(blobBytes)
    blob
  }

  //sBlobMetaDataList is sorted in asc order of offset
  protected def _getBlobsByOffsetAndLength(sBlobMetaDataList: List[(String, (Long, Int))], is: InputStream): Iterator[Blob] = {
    is.skip(sBlobMetaDataList.head._2._1)
    sBlobMetaDataList.map {
      case (propName, (offset, length)) =>
        val blobBytes: Array[Byte] = new Array[Byte](length)
        is.read(blobBytes)
        val blob = Blob.fromBytes(blobBytes)
        blob
    }.toIterator
  }

  override protected def getServer(nodeOrRelationId: NodeId): Int = {
    Math.abs(nodeOrRelationId % num).toInt
  }
}
