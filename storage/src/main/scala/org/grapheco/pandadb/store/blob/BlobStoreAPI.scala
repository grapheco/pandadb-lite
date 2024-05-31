package org.grapheco.pandadb.store.blob

import io.netty.buffer.{ByteBuf, PooledByteBufAllocator}
import org.apache.commons.io.IOUtils
import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.lynx.cypherplus.blob.BlobId
import org.grapheco.pandadb.blob.{BlobWithId, CoordinateBlobClient}
import org.grapheco.pandadb.serializer.{BaseSerializer, BlobSerializer}
import org.grapheco.pandadb.serializer.SBlobMetaDataSerializer
import org.grapheco.pandadb.store.meta.TypeManager.NodeId
import org.grapheco.pandadb.store.storage.{KeyValueDB, KeyValueDBTransaction, RocksDBStorageTX}
import org.grapheco.pandadb.store.transaction.{InternalTransaction, InternalTransactionStore}
import org.grapheco.pandadb.util.PluginUtil

import java.io.{ByteArrayInputStream, InputStream}
import scala.collection.mutable

class BlobStoreAPI(rocksDB: RocksDBStorageTX, arrayDB: Array[RocksDBStorageTX]=Array.empty[RocksDBStorageTX])
extends InternalTransactionStore {
  def beginTransaction(): BlobStoreTransactionAPI = {
    new BlobStoreTransactionAPI(rocksDB.beginTransaction(), arrayDB.map(_.beginTransaction()))
  }
  def close(): Unit = {
    if(arrayDB.nonEmpty) arrayDB.map(_.close())
    else rocksDB.close()
  }
}

class BlobStoreTransactionAPI (db:KeyValueDBTransaction, arrayDB: Array[KeyValueDBTransaction]=Array.empty[KeyValueDBTransaction])
  extends InternalTransaction with BaseSerializer with CoordinateBlobClient{


  private val allocator: PooledByteBufAllocator = PooledByteBufAllocator.DEFAULT
  private val riNum:Int = 9

  override def commit(): Unit = {
    if(arrayDB.nonEmpty) arrayDB.map(_.commit())
    else db.commit()
  }
  override def rollback(): Unit = {
    if(arrayDB.nonEmpty) arrayDB.map(_.rollback())
    else db.rollback()
  }
  override def close(): Unit = {
    if(arrayDB.nonEmpty) arrayDB.map(_.close())
    else db.close()
  }

  private def encodeKey(nodeOrRelationId: NodeId, bolbId: Long): Array[Byte] ={
    val _bytebuf = allocator.directBuffer()
    _bytebuf.writeLong(nodeOrRelationId)
    _bytebuf.writeLong(bolbId)
    BaseSerializer.releaseBuf(_bytebuf)
  }
  override def putBlobs(nodeOrRelationId: NodeId, blobs: mutable.Iterable[BlobWithId]): Unit = {
    if(arrayDB.nonEmpty){
      val index = Math.abs(nodeOrRelationId % riNum).toInt
      blobs.foreach(blob => arrayDB(index).put(encodeKey(nodeOrRelationId, blob.blobId.id1)
        , BlobSerializer.encodeBlob(blob.blob.getClass.getName.split("\\$")(0),blob.blob.toBytes())))
    }else {
      blobs.foreach(blob => db.put(encodeKey(nodeOrRelationId, blob.blobId.id1)
        , BlobSerializer.encodeBlob(blob.blob.getClass.getName.split("\\$")(0),blob.blob.toBytes())))
    }
  }

  def putSblobs(nodeOrRelationId: NodeId, stream: InputStream): Unit = {
    if(arrayDB.nonEmpty){
      val index = Math.abs(nodeOrRelationId % riNum).toInt
      arrayDB(index).put(BaseSerializer.encodeLong(nodeOrRelationId), IOUtils.toByteArray(stream))
    }else {
      db.put(BaseSerializer.encodeLong(nodeOrRelationId), IOUtils.toByteArray(stream))
    }
  }

  def getSblobs(nodeOrRelationId: NodeId): Array[Byte] ={
    if(arrayDB.nonEmpty){
      val index = Math.abs(nodeOrRelationId % riNum).toInt
      arrayDB(index).get(BaseSerializer.encodeLong(nodeOrRelationId))
    }else{
      db.get(BaseSerializer.encodeLong(nodeOrRelationId))
    }
  }

  override def rmBlobs(nodeIdOrRelationId: NodeId, blobIds: Iterator[BlobId]): Unit = ???

  override def getBlob(nodeId: NodeId, propertyName: String): Iterator[Blob] = {
    var value: Array[Byte] = Array.empty[Byte]
    if(arrayDB.nonEmpty){
      val index = Math.abs(nodeId % riNum).toInt
      value = arrayDB(index).get(BaseSerializer.encodeLong(nodeId))
    }else{
      value = db.get(BaseSerializer.encodeLong(nodeId))
    }
    val is: ByteArrayInputStream = new ByteArrayInputStream(value)
    val sBlobMetaDataList: List[(String, (Long, Int))] = _getSBlobMetaMap(is).filter(_._1.startsWith(s"${propertyName}-")).toList.sortBy(_._2._1)
    val blobs: Iterator[Blob] = _getBlobsByOffsetAndLength(sBlobMetaDataList, is)
    is.close()
    blobs
  }

  override def getBlob(nodeId: NodeId, propertyName: String, serialNum: Int): Blob = ???

  def getBlob(nodeOrRelationId: NodeId,blobId: BlobId): Blob = {
    if(arrayDB.nonEmpty){
      val index = Math.abs(nodeOrRelationId % riNum).toInt
      val classNameAndBytes = BlobSerializer.decodeBlob(arrayDB(index).get(encodeKey(nodeOrRelationId, blobId.id1)))
      val cm = PluginUtil.getCompanionMethod(classNameAndBytes._1, "fromBytes")
      cm._2.invoke(cm._1, classNameAndBytes._2).asInstanceOf[org.grapheco.lynx.cypherplus.Blob]
//      Blob.fromBytes(arrayDB(index).get(encodeKey(nodeOrRelationId, blobId.id1)))
    }else{
      val classNameAndBytes = BlobSerializer.decodeBlob(db.get(encodeKey(nodeOrRelationId, blobId.id1)))
      val cm = PluginUtil.getCompanionMethod(classNameAndBytes._1,"fromBytes")
      cm._2.invoke(cm._1,classNameAndBytes._2).asInstanceOf[org.grapheco.lynx.cypherplus.Blob]
//      Blob.fromBytes(db.get(encodeKey(nodeOrRelationId, blobId.id1)))
    }
  }

  def getBlobs(nodeOrRelationId:NodeId,blobIds:Iterator[BlobId]):Iterator[Blob] = {
    if(arrayDB.nonEmpty){
      val index = Math.abs(nodeOrRelationId % riNum).toInt
      blobIds.map(blobId => {
        val classNameAndBytes = BlobSerializer.decodeBlob(arrayDB(index).get(encodeKey(nodeOrRelationId, blobId.id1)))
        val cm = PluginUtil.getCompanionMethod(classNameAndBytes._1, "fromBytes")
        cm._2.invoke(cm._1, classNameAndBytes._2).asInstanceOf[org.grapheco.lynx.cypherplus.Blob]
//        Blob.fromBytes(arrayDB(index).get(encodeKey(nodeOrRelationId, blobId.id1.toLong)))
      })
    }else{
      blobIds.map(blobId => {
        val classNameAndBytes = BlobSerializer.decodeBlob(db.get(encodeKey(nodeOrRelationId, blobId.id1)))
        val cm = PluginUtil.getCompanionMethod(classNameAndBytes._1, "fromBytes")
        cm._2.invoke(cm._1, classNameAndBytes._2).asInstanceOf[org.grapheco.lynx.cypherplus.Blob]
//        Blob.fromBytes(db.get(encodeKey(nodeOrRelationId,blobId.id1.toLong)))
      })
    }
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
}
