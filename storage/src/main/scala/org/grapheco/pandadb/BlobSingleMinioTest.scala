package org.grapheco.pandadb

import com.typesafe.scalalogging.LazyLogging
import io.minio.{MinioClient, PutObjectArgs}
import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.blob.BlobId
import org.grapheco.pandadb.blob.DispatchClient.esClientAPI.client

import java.io.{ByteArrayInputStream, File, FileInputStream}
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
  //  val coreNum = Runtime.getRuntime().availableProcessors()
  implicit lazy val ec: ExecutionContextExecutorService = {
    ExecutionContext.fromExecutorService(Executors.newFixedThreadPool(20))
  }

  def main(args: Array[String]): Unit = {

    val file: File = new File(s"${args(0)}")
    //        val client = MinioClient.builder().endpoint("http://10.0.82.143:9001").credentials("myminioadmin", "myminioadmin").build()
    //    val client2 = MinioClient.builder().endpoint("http://10.0.82.143:9001").credentials("myminioadmin", "myminioadmin").build()
    val clientArr: Array[MinioClient] = new Array[MinioClient](20).map(_ => MinioClient.builder().endpoint("http://10.0.82.143:9001").credentials("myminioadmin", "myminioadmin").build())
    //    val dispatchClient = DispatchClient
    //    val statisticOut = new FileOutputStream(new File(s"${TestUtils.getModuleRootPath}/src/test/testInput/1.txt"))
    val startTime = System.currentTimeMillis()
    //    var flag = false
    //    var insertNum = new AtomicLong(0)
    //    /*创建计数线程，周期性报告上传进度*/
    //    new Thread(() => {
    //      while (!flag) {
    //        val elapse = System.currentTimeMillis() - startTime
    //        if (elapse % (1000) == 0) {
    //          statisticOut.write((elapse+"-"+insertNum+"\n").getBytes())
    //        }
    //        flag = elapse>=1000*60
    //      }
    //    }).start()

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
      //      insertNum.addAndGet(100)
    })
    logger.info(s"generate 100000 blobs cost ${(System.currentTimeMillis() - startTime) / 1000}s")
  }

  def blobGenerate(file: File): (BlobId, Blob) = {
    (BlobId(PandaInstanceContext.blobIdGenerator.nextId.toString), Blob.fromFile(file))
  }
}
