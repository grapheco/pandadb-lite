package org.grapheco.pandadb.sblob.importer

import io.minio.{BucketExistsArgs, MakeBucketArgs, MinioClient, PutObjectArgs}
import org.grapheco.pandadb.sblob.importer.MinioTypeManager.ObjectName

import java.io.InputStream

case class MinIOBlobWriter(sBlobImportCmd: SBlobImportCmd, bucketName: String) extends BlobWriter {

  private val minioClient: MinioClient = {
    val client :MinioClient = MinioClient.builder().endpoint(sBlobImportCmd.endPoint).credentials(sBlobImportCmd.accessKey, sBlobImportCmd.secretKey).build()
    if (!client.bucketExists(BucketExistsArgs.builder().bucket(bucketName).build()))
      client.makeBucket(MakeBucketArgs.builder().bucket(bucketName).build())
    client
  }

  def putBlob(objectName: ObjectName, stream: InputStream): Boolean = {
    minioClient.putObject(PutObjectArgs.builder().bucket(bucketName).`object`(objectName).stream(stream, stream.available(), -1).build())
    stream.close()
    true
  }
}
