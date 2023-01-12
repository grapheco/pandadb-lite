package org.grapheco.pandadb

import com.typesafe.scalalogging.LazyLogging
import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.blob.DispatchClient
import org.grapheco.pandadb.store.meta.TypeManager.{NodeId, PropertyId}
import org.grapheco.pandadb.test.TestUtils
import org.junit.BeforeClass

import java.io.File
import java.util.concurrent.Executors
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.duration.Duration
import scala.concurrent.{Await, ExecutionContext, ExecutionContextExecutorService, Future}


object BlobTest extends LazyLogging{
//  val _dbPath: String = s"${TestUtils.getModuleRootPath}/testOutput/blobTest"
//  var nodeMetaDB: KeyValueDB = _
//  var nodeStore: NodeStoreAPI = _
//  var relationMetaDB: KeyValueDB = _
//  var relationshipStore: RelationshipStoreAPI = _
  val nodeGenerator:NodeGenerator = NodeGenerator()
  val coreNum = Runtime.getRuntime().availableProcessors()
  implicit lazy val ec: ExecutionContextExecutorService = {
    ExecutionContext.fromExecutorService(Executors.newFixedThreadPool( coreNum/4))
  }

  def main(args: Array[String]): Unit = {

    val file:File = new File(s"${args(0)}")
//    val file:File = new File(s"D:\\code\\pandadb-v0.4.5\\storage\\src\\test\\testInput\\1.jpg")

//    PandaInstanceContext.setMinioEndPoint("http://10.0.82.143:9001,http://10.0.82.145:9001,http://10.0.82.146:9001,http://10.0.82.147:9001,http://10.0.82.148:9001")
    PandaInstanceContext.setMinioEndPoint(args(2))
    PandaInstanceContext.setMinioAccessKey("myminioadmin")
    PandaInstanceContext.setMinioSecretKey("myminioadmin")
    PandaInstanceContext.setMinioBucketName(s"${args(1)}")
//    PandaInstanceContext.setMinioBucketName(s"test22-bucket")
    PandaInstanceContext.setBlobESHostName("10.0.82.141")
    PandaInstanceContext.setBlobESPort(9200)

    val dispatchClient = DispatchClient
    dispatchClient.showCoreNum()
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
    val datasource = new ArrayBuffer[(NodeId, Array[(PropertyId, Array[Blob])])]()
    var count = 0
    val taskArray = new ArrayBuffer[Future[Boolean]]()
    for(i<- 0 until 50000){
      val input: (NodeId, Array[(PropertyId, Array[Blob])]) = nodeGenerator.generateNodeNew(file)
      datasource.append(input)
      count +=1
      if(count %1000 ==0){
        val future = Future {
          val data = datasource.toArray
          datasource.clear()
          dispatchClient.putBlobs(data)
        }
        taskArray.append(future)
        count = 0
      }
    }
//    val taskArray: Array[Future[Boolean]] = new Array[Int](50000).map(item => {
//      val input: (NodeId, Array[(PropertyId, Array[Blob])]) = nodeGenerator.generateNodeNew(file)
//      datasource(count) = input
//      count +=1
//      if(count == 1000) {
//      Future {
//        dispatchClient.putBlobs(datasource.toArray)
//      }
//      datasource.clear()
//        count = 0
//      }
//    })
    taskArray.foreach(x => {
      Await.result(x, Duration.Inf)
      //      insertNum.addAndGet(100)
    })
    logger.info(s"generate 50000 node cost ${(System.currentTimeMillis() - startTime)/1000}s")
  }
}
