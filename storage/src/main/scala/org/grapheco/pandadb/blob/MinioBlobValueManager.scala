package org.grapheco.pandadb.blob

import _root_.org.grapheco.lynx.cypherplus.{Blob,BlobWithId}
import _root_.org.grapheco.lynx.cypherplus.blob.BlobId
import _root_.org.grapheco.pandadb.PandaInstanceContext
import _root_.org.apache.commons.io.IOUtils
import io.minio._
import io.minio.messages.DeleteObject

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, ObjectInputStream}
import scala.collection.JavaConverters.asJavaIterableConverter
import scala.collection.mutable.ArrayBuffer


object MinioClientFactory {
  private val endPoint: String = PandaInstanceContext.getMinioEndPoint()
  private val accessKey: String = PandaInstanceContext.getMinioAccessKey()
  private val secretKey: String = PandaInstanceContext.getMinioSecretKey()
  private val bucketName: String = PandaInstanceContext.getMinioBucketName()
  private lazy val minioClient: MinioClient = MinioClient.builder().endpoint(endPoint).credentials(accessKey, secretKey).build()

  def getMinioBlobValueManager(): Option[MinioBlobValueManager] = {
    if (endPoint.nonEmpty && accessKey.nonEmpty && secretKey.nonEmpty && bucketName.nonEmpty) {
      initBucket()
      Some(MinioBlobValueManager(minioClient, bucketName))
    }
    else None
  }

  private def initBucket(): Unit = {
    if (!minioClient.bucketExists(BucketExistsArgs.builder().bucket(bucketName).build())) {
      minioClient.makeBucket(MakeBucketArgs.builder().bucket(bucketName).build())
    }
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
    Blob.setId(blob,blobId)
  }

  override def rmBlob(blobId: BlobId): Boolean = {
    minioClient.removeObject(
      RemoveObjectArgs.builder().bucket(bucketName).`object`(blobId.id1.toString).build()
    )
    true
  }

  override def rmBlobs(iterator: Iterator[BlobId]): Boolean = {
    val objects: ArrayBuffer[DeleteObject] = ArrayBuffer[DeleteObject]()
    iterator.foreach(x => objects += new DeleteObject(x.id1.toString))
    val response = minioClient.removeObjects(RemoveObjectsArgs.builder().bucket(bucketName).objects(objects.asJava).build())
    response.forEach { r =>
      val deleteErr = r.get()
    }
    true
  }
}
