import ClientTest.testConnectionPort
import org.apache.commons.io.FileUtils
import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.composite.LynxList
import org.grapheco.lynx.types.property.LynxString
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.client.PandaClient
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

object ClientTest {
  val testConnectionPort = 7600
  val dbPath: String = s"${TestUtils.getModuleRootPath}/testSpace/testBase"
  PandaInstanceContext.setAIPMClientIP("10.0.82.148:8283")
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
class ClientTest {

  val client: PandaClient = new PandaClient("127.0.0.1", testConnectionPort)

  @Test
  def test(): Unit = {
    client.query("create (a:DB{name: 'panda1'})-[:use]->(b:RocksDB1);")
    client.query("create (a:DB{name: 'panda2'})-[:use]->(b:RocksDB2);")
    val iter: Iterator[Map[String, LynxValue]] = client.query("Match(n2) Return id(n2);")
    val l = iter.next().get("id(n2)").get.value.asInstanceOf[Long]
    println(l)
    iter.foreach(next => println(next.mkString))
  }

//  @Test
//  def testBlob(): Unit = {
//    client.query("Create(a:BlobNode)")
//    client.query(s"Match(n:BlobNode) Set n.photo=Blob.fromFile('${TestUtils.getModuleRootPath}/testSpace/testInput/car1.jpg');")
//    val prop = s"Blob.fromFile('${TestUtils.getModuleRootPath}/testSpace/testInput/car1.jpg')"
//    client.query(s"Create(a:BlobNode{photo:${prop}})")
////    client.query("Match(n:BlobNode) Set n.photo=Blob.fromFile('D:/code/gitlab/pandadb-v0.4/tools/client/testSpace/testInput/car1.jpg');")
//    val actualPlateNum = client.query("Match(n:BlobNode) Return n.photo->plateNum as plateNum;").next()
//      .get("plateNum").get.asInstanceOf[LynxList].value.head.asInstanceOf[LynxString].value
//    Assert.assertEquals("苏E730V7", actualPlateNum)
//  }

  @After
  def shutdown():Unit = {
    client.shutdown()
  }

}
