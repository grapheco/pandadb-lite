import ClientBlobTest.testConnectionPort
import org.apache.commons.io.FileUtils
import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.composite.LynxList
import org.grapheco.lynx.types.property.{LynxBoolean, LynxString}
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.client.PandaDBDriver
import org.grapheco.pandadb.server.PandaDBServer
import org.grapheco.pandadb.test.TestUtils
import org.junit._

import java.io.File
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.Future

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 16:55 2022/4/1
 * @Modified By:
 */

object ClientBlobTest {
  val testConnectionPort = 7600
  val dbPath: String = s"${TestUtils.getModuleRootPath}/testSpace/testBase"
//  PandaInstanceContext.setAIPMClientIP("10.0.82.148:8283")
  PandaInstanceContext.setAIPMClientIP("10.0.82.211:8283")
  PandaInstanceContext.setMinioEndPoint("http://10.0.82.143:9001")
  PandaInstanceContext.setMinioAccessKey("myminioadmin")
  PandaInstanceContext.setMinioSecretKey("myminioadmin")
  PandaInstanceContext.setMinioBucketName("blob-test")
  val server: PandaDBServer = new PandaDBServer(testConnectionPort, dbPath)
  @BeforeClass
  def init(): Unit = {
    //start the server
    Future{server.start()}
  }

  @AfterClass
  def after(): Unit = {
    server.shutdown
    val dbFile: File = new File(dbPath)
    if(dbFile.exists()) FileUtils.deleteDirectory(new File(dbPath))
  }
}
class ClientBlobTest {

  val client: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort)

  @Test
  def test(): Unit = {
    client.query("create (a:DB{name: 'panda1'})-[:use]->(b:RocksDB1);")
    client.query("create (a:DB{name: 'panda2'})-[:use]->(b:RocksDB2);")
    val iter: Iterator[Map[String, LynxValue]] = client.query("Match(n2) Return id(n2);")
    val l = iter.next().get("id(n2)").get.value.asInstanceOf[Long]
    println(l)
    iter.foreach(next => println(next.mkString))
  }

  @Test
  def plateNumTest(): Unit = {
    val prop = s"Blob.fromFile('${TestUtils.getModuleRootPath}/testSpace/testInput/car1.jpg')"
    client.query(s"Create(a:car{photo:${prop}})")
    val v: Map[String, LynxValue] = client.query("Match(n:car) Return n.photo->plateNum;").next()
    val actualPlateNum = v.get("n.photo->plateNum").get.asInstanceOf[LynxList].value.head.asInstanceOf[LynxString].value
    Assert.assertEquals("苏E730V7", actualPlateNum)
  }

  /**
   * 1.AIPM cannot work when one prop contains multi-blob
   */
  @Test
  def insertMultiBlobIntoPro():Unit = {
    val prop = s"[Blob.fromFile('${TestUtils.getModuleRootPath}/testSpace/testInput/car1.jpg'),Blob.fromFile('${TestUtils.getModuleRootPath}/testSpace/testInput/car2.jpg')]"
    client.query(s"Create(a:BlobNode{photo:${prop}})")
    client.query("Match(n:BlobNode) Return n.photo->plateNum as plateNum;").next()
      .get("plateNum").get.asInstanceOf[LynxList].value.foreach(v => println(v.asInstanceOf[LynxString].value))
  }

  @Test
  def objectDetectTest():Unit = {
    val prop = s"Blob.fromFile('${TestUtils.getModuleRootPath}/testSpace/testInput/banana.jpg')"
    client.query(s"Create(a:fruit{image:${prop}})")
    val v: Map[String, LynxValue] = client.query("Match(n:fruit) Return n.image->objectName as imageClassification;").next()
    val fruit = v.get("imageClassification").get.asInstanceOf[LynxList].value.head.asInstanceOf[LynxString].value
    Assert.assertEquals("banana", fruit)
  }

  @Test
  def faceTest():Unit = {
    val prop = s"Blob.fromFile('${TestUtils.getModuleRootPath}/testSpace/testInput/bluejoe2.jpg')"
    client.query(s"Create(a:teacher{image:${prop}})")
    val v: Map[String, LynxValue] = client.query("Match(n:teacher) Return n.image->extractFaceFeature as faceFeature;").next()
    val face = v.get("faceFeature").get.asInstanceOf[LynxList].value.head
    println(face)
//    Assert.assertEquals("banana", fruit)
  }

  @After
  def shutdown():Unit = {
    client.shutdown()
  }

}
