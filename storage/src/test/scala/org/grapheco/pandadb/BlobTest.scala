package org.grapheco.pandadb

import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.BlobTest._
import org.grapheco.pandadb.blob.DispatchClient
import org.grapheco.pandadb.test.TestUtils
import org.junit.{BeforeClass, Test}

import java.io.{ByteArrayInputStream, File, FileOutputStream}
import java.util.concurrent.{ArrayBlockingQueue, Executors, ThreadPoolExecutor, TimeUnit}
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.duration.Duration
import scala.concurrent.{Await, ExecutionContext, ExecutionContextExecutorService, Future}


object BlobTest {
//  val _dbPath: String = s"${TestUtils.getModuleRootPath}/testOutput/blobTest"
//  var nodeMetaDB: KeyValueDB = _
//  var nodeStore: NodeStoreAPI = _
//  var relationMetaDB: KeyValueDB = _
//  var relationshipStore: RelationshipStoreAPI = _
  val nodeGenerator:NodeGenerator = NodeGenerator()
  val file:File = new File(s"${TestUtils.getModuleRootPath}/src/test/testInput/1.jpg")
  val coreNum = Runtime.getRuntime().availableProcessors()
  implicit lazy val ec: ExecutionContextExecutorService = {
    ExecutionContext.fromExecutorService(Executors.newFixedThreadPool( coreNum/ 4))
  }

  @BeforeClass
  def init(): Unit = {
//    val file = new File(_dbPath)
//    if (file.exists()) FileUtils.deleteDirectory(file)
    PandaInstanceContext.setMinioEndPoint("http://10.0.82.143:9001,http://10.0.82.145:9001,http://10.0.82.146:9001,http://10.0.82.147:9001,http://10.0.82.148:9001")
    PandaInstanceContext.setMinioAccessKey("myminioadmin")
    PandaInstanceContext.setMinioSecretKey("myminioadmin")
    PandaInstanceContext.setMinioBucketName("test1-bucket")
    PandaInstanceContext.setBlobESHostName("10.0.82.141")
    PandaInstanceContext.setBlobESPort(9200)
  }

//  @AfterClass
//  def clean(): Unit = {
//    val file = new File(_dbPath)
//    if (file.exists()) FileUtils.deleteDirectory(file)
//  }
}

class BlobTest {

  @Test
  def test(): Unit = {
    val dispatchClient = DispatchClient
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

    val taskArray:Array[Future[Boolean]] = new Array[Int](50000).map(item=>{
      Future {
        val input = nodeGenerator.generateNode(file)
        dispatchClient.putBlobs(input._1, input._2)
      }
    })
    taskArray.foreach(x=>{
      Await.result(x,Duration.Inf)
//      insertNum.addAndGet(100)
    })
    println(s"generate 100 node cost ${(System.currentTimeMillis()-startTime)}ms")
  }

  @Test
  def test1():Unit = {
    val startTime = System.currentTimeMillis()
    val taskArray: Array[Future[Boolean]] = new Array[Int](50000).map(item => {
      Future {
        val data = nodeGenerator.generateNode(file)
        true
      }
    })
    taskArray.foreach(x=>Await.result(x,Duration.Inf))
    println(s"generate 100 node cost ${(System.currentTimeMillis()-startTime)/1000}s")
    println(s"coreNum:${coreNum}")
  }

  @Test
  def test2():Unit = {
    val blob = Blob.fromFile(file)
    val start = System.currentTimeMillis()
    val bais = new ByteArrayInputStream(blob.toBytes())
    bais.close()
    println(s"cost ${System.currentTimeMillis()-start}")
  }

}
