import ClientTest.testConnectionPort
import org.apache.commons.io.FileUtils
import org.grapheco.lynx.types.LynxValue
import org.grapheco.pandadb.client.PandaClient
import org.grapheco.pandadb.server.PandaDBServer
import org.grapheco.pandadb.test.TestUtils
import org.junit.{AfterClass, BeforeClass, Test}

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
  val server: PandaDBServer = new PandaDBServer(testConnectionPort, dbPath)
  @BeforeClass
  def init(): Unit = {
    val dbFile: File = new File(dbPath)
    if(dbFile.exists()){
      FileUtils.deleteDirectory(new File(dbPath))
    }
    //start the server
    Future{server.start()}
  }

  @AfterClass
  def after(): Unit = {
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
    val iter: Iterator[Map[String, LynxValue]] = client.query("Match(n2) Return n2;")
    iter.foreach(next => println(next.mkString))
  }

  @Test
  def testStatistics: Unit = {
    val map = client.queryStatistics()
    map
  }

}
