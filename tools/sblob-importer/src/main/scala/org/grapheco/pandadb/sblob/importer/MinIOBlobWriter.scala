package org.grapheco.pandadb.sblob.importer

import io.minio.{MinioClient, PutObjectArgs}
import org.grapheco.pandadb.sblob.importer.MinioTypeManager.ObjectName

import java.io.InputStream
import java.util.concurrent.Executors
import scala.concurrent.duration.Duration
import scala.concurrent.{Await, ExecutionContext, ExecutionContextExecutorService, Future}

case class MinIOBlobWriter(minioClient: MinioClient, bucketName: String) {

  val coreNum = Runtime.getRuntime().availableProcessors()
  implicit lazy val ec: ExecutionContextExecutorService =
    ExecutionContext.fromExecutorService(Executors.newFixedThreadPool(coreNum / 4))

//  This function is not used.
  def putBlobs(iterator: Iterator[(ObjectName, InputStream)]): Boolean = {
    iterator.map(kvs => {
      val stream = kvs._2
      Future {
        minioClient.putObject(PutObjectArgs.builder().bucket(bucketName).`object`(kvs._1).stream(stream, stream.available(), -1).build())
        stream.close()
      }
    }).foreach(Await.result(_,Duration.Inf))
    true
  }

  def putBlob(objectName: ObjectName,stream: InputStream):Boolean = {
    minioClient.putObject(PutObjectArgs.builder().bucket(bucketName).`object`(objectName).stream(stream, stream.available(), -1).build())
    stream.close()
    true
  }

  def releaseResource():Unit = {
    ec.shutdown()
  }
}
