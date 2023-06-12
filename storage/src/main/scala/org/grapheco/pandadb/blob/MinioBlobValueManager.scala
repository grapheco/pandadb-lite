package org.grapheco.pandadb.blob

import _root_.org.apache.commons.io.IOUtils
import _root_.org.grapheco.lynx.cypherplus.Blob
import _root_.org.grapheco.pandadb.PandaInstanceContext
import _root_.org.grapheco.pandadb.exception.PandaDBException
import _root_.org.grapheco.pandadb.store.meta.TypeManager.NodeId
import io.minio._
import io.minio.messages.DeleteObject

import java.io.{ByteArrayInputStream, InputStream}
import java.time.ZonedDateTime
import scala.collection.JavaConverters.asJavaIterableConverter
import scala.collection.mutable.ArrayBuffer


object MinioClientFactory {
  private val endPoint: String = {
    try {
      PandaInstanceContext.getMinioEndPoint()
    } catch {
      case ex: Exception => throw new PandaDBException("please configure for storing unstructured data in pandadb.conf!")
    }
  }
  private val accessKey: String = PandaInstanceContext.getMinioAccessKey()
  private val secretKey: String = PandaInstanceContext.getMinioSecretKey()
  private val bucketName: String = PandaInstanceContext.getMinioBucketName()

  def getMinioBlobValueManager(): Option[MinioBlobValueManager] = {
    if (endPoint.nonEmpty && accessKey.nonEmpty && secretKey.nonEmpty && bucketName.nonEmpty) {
      val minioClient: MinioClient = MinioClient.builder().endpoint(endPoint).credentials(accessKey, secretKey).build()
      if (!minioClient.bucketExists(BucketExistsArgs.builder().bucket(bucketName).build())) {
        minioClient.makeBucket(MakeBucketArgs.builder().bucket(bucketName).build())
      }
      Some(MinioBlobValueManager(minioClient, bucketName))
    }
    else None
  }

  def getMinioBlobValueManagerArr(): Array[MinioBlobValueManager] = {
    val endPointArr = endPoint.split(",")
    val minioClientArr = endPointArr.map(address => MinioBlobValueManager(
      MinioClient.builder().endpoint(address).credentials(accessKey, secretKey).build(), bucketName))
    minioClientArr.foreach { client =>
      if (!client.minioClient.bucketExists(BucketExistsArgs.builder().bucket(bucketName).build())) client.minioClient.makeBucket(MakeBucketArgs.builder().bucket(bucketName).build())
    }
    minioClientArr
  }

}

case class MinioBlobValueManager(minioClient: MinioClient, bucketName: String) extends BlobValueManager {

  override def putBlob(blobId: BlobId, blob: Blob): Boolean = {
    val bais = new ByteArrayInputStream(blob.toBytes())
    minioClient.putObject(
      PutObjectArgs.builder()
        .bucket(bucketName)
        .`object`(blobId.id1.toString)
        .stream(bais, blob.length, -1)
        .contentType(blob.mimeType.text)
        .build()
    )
    bais.close()
    true
  }

  def putSblobs(nodeOrRelationId: NodeId, stream: InputStream): Boolean ={
    minioClient.putObject(
      PutObjectArgs.builder()
        .bucket(bucketName)
        .`object`(nodeOrRelationId.toString)
        .stream(stream, stream.available(), -1)
        .build())
    stream.close()
    true
  }

  override def putBlobs(iterator: Iterator[(BlobId, Blob)]): Boolean = {
    val inputstreamArr = new ArrayBuffer[InputStream]()
    val objects: Iterator[SnowballObject] = iterator.map(v => {
      val stream = new ByteArrayInputStream(v._2.toBytes())
      inputstreamArr.append(stream)
      new SnowballObject(v._1.id1, stream,stream.available(),ZonedDateTime.now())
    })
    minioClient.uploadSnowballObjects(UploadSnowballObjectsArgs.builder().bucket(bucketName).objects(objects.toIterable.asJava).build())
    inputstreamArr.foreach(_.close())
    true
  }

  override def getBlob(blobId: BlobId): Blob = {
    val is = minioClient.getObject(GetObjectArgs.builder().bucket(bucketName).`object`(blobId.id1.toString).build())
    val bytes = IOUtils.toByteArray(is)
    is.close()
    val blob = Blob.fromBytes(bytes)
    blob
  }
  override def getStream(objectName: String): InputStream = {
    minioClient.getObject(GetObjectArgs.builder().bucket(bucketName).`object`(objectName).build())
  }

  override def getBlobs(blobIds: Iterator[BlobId]): Iterator[Blob] = {
    blobIds.map(blobIds => getBlob(blobIds))
  }

  override def rmBlob(blobId: BlobId): Boolean = {
    minioClient.removeObject(
      RemoveObjectArgs.builder().bucket(bucketName).`object`(blobId.id1.toString).build()
    )
    true
  }

  override def rmBlobs(iterator: Iterator[BlobId]): Boolean = {
    val deleteObjects = iterator.map(blobId => new DeleteObject(blobId.id1.toString))
    val response = minioClient.removeObjects(RemoveObjectsArgs.builder().bucket(bucketName).objects(deleteObjects.toIterable.asJava).build())
    response.forEach { r =>
      val deleteErr = r.get()
    }
    true
  }
}
