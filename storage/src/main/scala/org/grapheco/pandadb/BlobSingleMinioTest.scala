package org.grapheco.pandadb

import com.typesafe.scalalogging.LazyLogging
import io.minio.{GetObjectArgs, MinioClient, PutObjectArgs}
import org.apache.commons.io.IOUtils
import org.apache.http.HttpHost
import org.elasticsearch.action.index.IndexRequest
import org.elasticsearch.client.{RequestOptions, RestClient, RestHighLevelClient}
import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.blob.BlobId
import org.grapheco.pandadb.blob.DispatchClient.esClientAPI.client

import java.io.{ByteArrayInputStream, File, FileInputStream, InputStream}
import java.text.SimpleDateFormat
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import java.util.Date
import java.util.concurrent.Executors
import scala.concurrent.duration.Duration
import scala.concurrent.{Await, ExecutionContext, ExecutionContextExecutorService, Future}


object BlobSingleMinioTest extends LazyLogging {
  //  val _dbPath: String = s"${TestUtils.getModuleRootPath}/testOutput/blobTest"
  //  var nodeMetaDB: KeyValueDB = _
  //  var nodeStore: NodeStoreAPI = _
  //  var relationMetaDB: KeyValueDB = _
  //  var relationshipStore: RelationshipStoreAPI = _
  //  val nodeGenerator: NodeGenerator = NodeGenerator()
  //  //  val coreNum = Runtime.getRuntime().availableProcessors()


  def main(args: Array[String]): Unit = {
    val startTime = System.currentTimeMillis()
    val coreNum = Runtime.getRuntime().availableProcessors()
    implicit val ec: ExecutionContextExecutorService =
      ExecutionContext.fromExecutorService(Executors.newFixedThreadPool(coreNum / 4))
    val dataPath = args(0)
//    getBlob(args)
    val minioClient:MinioClient = MinioClient.builder().endpoint(args(1)).credentials(args(2),args(3)).build()
    val dir = new File(dataPath)
    val files = dir.listFiles()
    val writer = MinIOBlobWriter(minioClient, args(4))
    files.map(file=>Future{
      val stream = new FileInputStream(file)
      writer.putBlob(file.getName, stream)
    }).foreach(Await.result(_,Duration.Inf))
    ec.shutdown()
    logger.info(s"write 5w BigBLOB cost ${(System.currentTimeMillis()-startTime)/1000}s")
  }

  def time: String = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))

  private def getBlob(args: Array[String]) = {
    val minioClient: MinioClient = MinioClient.builder().endpoint("http:10.0.82.148:9001").credentials("myminioadmin", "myminioadmin").build()
    //    val startTime = System.currentTimeMillis()
    //    //    batchUploadBlob(args)
    ////    val bytes = IOUtils.toByteArray(stream)
    //    val getClientDataTime = System.currentTimeMillis()
    //    logger.info(s"获取object所用时间：${getClientDataTime - startTime}ms")
//    for (i <- 0 to 99) {
//    val i = args(0).toInt
//    val objectName = args(1)
    for (i <- 0 to 99){
      val time1 = System.currentTimeMillis()
      val objectName = s"aa${i}"
      val stream: InputStream = minioClient.getObject(
        GetObjectArgs.builder().bucket("concurrent-3-bucket").`object`(objectName).build()
      )
      val offset = i * 4096
      stream.skip(offset)
      val byteArr = new Array[Byte](4096)
      stream.read(byteArr)
      //      val until = offset + 4096
      //      val blob = Blob.fromBytes(bytes.slice(offset, until))
      val blob = Blob.fromBytes(byteArr)
      val time2 = System.currentTimeMillis()
      stream.close()
      logger.info(s"${time} read blob cost ${(time2 - time1)}ms,offset:${offset},len:4096,objectName:${objectName}")
    }
//    }
    //    val blob = Blob.fromBytes(bytes.slice(offset, offset + len))
    //    val byteArray = new Array[Byte](len)
    //    stream.read(byteArray, offset, len)
    //    val blob = Blob.fromBytes(byteArray)
  }

  private def batchUploadBlob(args: Array[String]): Unit = {
    implicit lazy val ec: ExecutionContextExecutorService = {
      ExecutionContext.fromExecutorService(Executors.newFixedThreadPool(20))
    }
    val file: File = new File(s"${args(0)}")
    val clientArr: Array[MinioClient] = new Array[MinioClient](20).map(_ => MinioClient.builder().endpoint("http://10.0.82.143:9001").credentials("myminioadmin", "myminioadmin").build())
    val startTime = System.currentTimeMillis()

    val taskArray: Array[Future[Boolean]] = new Array[Int](100000).zipWithIndex.map(item => {
      Future {
        val input = blobGenerate(file)
        val bais = new ByteArrayInputStream(input._2.toBytes())
        clientArr(item._2 % 20).putObject(
          PutObjectArgs.builder()
            .bucket(s"${args(1)}")
            .`object`(input._1.id1.toString)
            .stream(bais, input._2.length, -1)
            .contentType(input._2.mimeType.text)
            .build()
        )
        bais.close()
        true
      }
    })
    taskArray.foreach(x => {
      Await.result(x, Duration.Inf)
    })
    logger.info(s"generate 100000 blobs cost ${(System.currentTimeMillis() - startTime) / 1000}s")
  }

  def blobGenerate(file: File): (BlobId, Blob) = {
    (BlobId(PandaInstanceContext.blobIdGenerator.nextId.toString), Blob.fromFile(file))
  }
}
