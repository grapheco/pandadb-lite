package org.grapheco.pandadb.store.blob

import io.netty.buffer.{ByteBuf, PooledByteBufAllocator}
import org.apache.commons.io.IOUtils
import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.blob.{BlobId, BlobWithId, CoordinateBlobClient}
import org.grapheco.pandadb.serializer.BaseSerializer
import org.grapheco.pandadb.serializer.SBlobMetaDataSerializer
import org.grapheco.pandadb.store.meta.TypeManager.NodeId
import org.grapheco.pandadb.store.storage.KeyValueDB

import java.io.{ByteArrayInputStream, InputStream}
import scala.collection.mutable

/**
 * @Author: RenHao
 * @Description:
 * @Date: Created at 12/23/23 5:35 PM
 * @Modified By:
 */
class BlobArrayStoreAPI(arraydb: Array[KeyValueDB]) extends CoordinateBlobClient with BaseSerializer{

  private val allocator: PooledByteBufAllocator = PooledByteBufAllocator.DEFAULT

  private def encodeKey(nodeOrRelationId: NodeId, bolbId: Long): Array[Byte] ={
    val _bytebuf = allocator.directBuffer()
    _bytebuf.writeLong(nodeOrRelationId)
    _bytebuf.writeLong(bolbId)
    BaseSerializer.releaseBuf(_bytebuf)
  }
  override def putBlobs(nodeOrRelationId: NodeId, blobs: mutable.Iterable[BlobWithId]): Unit = {
    val index = Math.abs(nodeOrRelationId%10).toInt
    blobs.foreach(blob=>arraydb(index).put(encodeKey(nodeOrRelationId,blob.blobId.id1.toLong),blob.blob.toBytes()))
  }

  def putSblobs(nodeOrRelationId: NodeId, stream: InputStream): Unit = {
    val index = Math.abs(nodeOrRelationId%10).toInt
    arraydb(index).put(BaseSerializer.encodeLong(nodeOrRelationId), IOUtils.toByteArray(stream))
  }

  def getSblobs(nodeOrRelationId: NodeId): Array[Byte] ={
    val index = Math.abs(nodeOrRelationId%10).toInt
    arraydb(index).get(BaseSerializer.encodeLong(nodeOrRelationId))
  }

  override def rmBlobs(nodeIdOrRelationId: NodeId, blobIds: Iterator[BlobId]): Unit = ???

  override def getBlob(nodeId: NodeId, propertyName: String): Iterator[Blob] = {
    val index = Math.abs(nodeId%10).toInt
    val value = arraydb(index).get(BaseSerializer.encodeLong(nodeId))
    val is: ByteArrayInputStream = new ByteArrayInputStream(value)
    val sBlobMetaDataList: List[(String, (Long, Int))] = _getSBlobMetaMap(is).filter(_._1.startsWith(s"${propertyName}-")).toList.sortBy(_._2._1)
    val blobs: Iterator[Blob] = _getBlobsByOffsetAndLength(sBlobMetaDataList, is)
    is.close()
    blobs
  }

  override def getBlob(nodeId: NodeId, propertyName: String, serialNum: Int): Blob = ???

  def getBlob(nodeOrRelationId: NodeId,blobId: BlobId):Blob = {
    val index = Math.abs(nodeOrRelationId%10).toInt
    Blob.fromBytes(arraydb(index).get(encodeKey(nodeOrRelationId, blobId.id1.toLong)))
  }

  def getBlobs(nodeOrRelationId:NodeId,blobIds:Iterator[BlobId]):Iterator[Blob] = {
    val index = Math.abs(nodeOrRelationId%10).toInt
    blobIds.map(blobId => Blob.fromBytes(arraydb(index).get(encodeKey(nodeOrRelationId,blobId.id1.toLong))))
  }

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

  override protected def getServer(nodeOrRelationId: NodeId): Int = ???

  def close(): Unit ={
    arraydb.foreach(_.close())
  }
}
