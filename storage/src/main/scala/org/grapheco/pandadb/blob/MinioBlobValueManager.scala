package org.grapheco.pandadb.blob

import _root_.org.apache.commons.io.IOUtils
import _root_.org.grapheco.lynx.cypherplus.Blob
import _root_.org.grapheco.pandadb.{PandaDBException, PandaInstanceContext}
import io.minio._
import io.minio.messages.DeleteObject

import java.io.ByteArrayInputStream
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

  def getMinioBlobValueManagerArr(): Array[BlobValueManager] = {
    val endPointArr = endPoint.split(",")
    val minioClients = new ArrayBuffer[MinioBlobValueManager]()
    endPointArr.foreach(address => minioClients.append(MinioBlobValueManager(
      MinioClient.builder().endpoint(address).credentials(accessKey, secretKey).build(), bucketName)))
    val client = minioClients(0).minioClient
    if (!client.bucketExists(BucketExistsArgs.builder().bucket(bucketName).build())) {
      client.makeBucket(MakeBucketArgs.builder().bucket(bucketName).build())
    }
    minioClients.toArray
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
    true
  }

  override def putBlobs(iterator: Iterator[(BlobId, Blob)]): Boolean = {
    iterator.foreach(item => putBlob(item._1, item._2))
    true
  }

  override def getBlob(blobId: BlobId): Blob = {
    val is = minioClient.getObject(GetObjectArgs.builder().bucket(bucketName).`object`(blobId.id1.toString).build())
    val bytes = IOUtils.toByteArray(is)
    is.close()
    val blob = Blob.fromBytes(bytes)
    blob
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
