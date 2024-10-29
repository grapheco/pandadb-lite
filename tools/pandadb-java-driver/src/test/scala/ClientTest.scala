import ClientTest.testConnectionPort
import org.grapheco.lynx.LynxResult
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

object ClientTest {
  PandaInstanceContext.setClientIPWhiteList(Some("127.0.0.1/32"))
  val testConnectionPort = 7898
  val confPath: String = s"${TestUtils.getModuleRootPath}/testSpace/pandadb.conf"
  val pandaHomePath: String = s"${TestUtils.getModuleRootPath}/testSpace/testBase"
  PandaInstanceContext.initialize(confPath, pandaHomePath)
  val server: PandaDBServer = new PandaDBServer(testConnectionPort)
  @BeforeClass
  def init(): Unit = {
    //start the server
    Future{server.start()}
  }

  @AfterClass
  def after(): Unit = {
    server.shutdown
    val dbFile: File = new File(pandaHomePath)
    if(dbFile.exists()) TestUtils.checkAndDeleteFolder(pandaHomePath)
  }
}
class ClientTest {
  @Test
  def testWrongIP(): Unit = {
    PandaInstanceContext.setClientIPWhiteList(Some("10.0.0.0/8"))
    try {new PandaDBDriver("127.0.0.1", testConnectionPort, "panda", "panda")}
    catch {
      case e: Exception => assert(e.getMessage.contains("Reason: client IP"))
    }
  }

  @Test
  def testWrongPwd(): Unit = {
    try {new PandaDBDriver("127.0.0.1", testConnectionPort, "panda", "panda")}
    catch {
      case e: Exception => assert(e.getMessage.contains("password wrong!"))
    }
  }


  @Test
  def testUsage(): Unit = {
    val client: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "panda", "panda")//default db user
    val session = client.session()
    session.run("create (a:test{name: 'test', id:1})-[:test]->(b:test);")
    val tx = session.beginTransaction()
    val result: LynxResult = tx.executeQuery("Match c = (n)-[r]-(p) Return n.id, n.name, n, r, c")
    result.show()
    tx.commit()
    tx.close()
    session.close()
    client.shutdown()
  }

  @Test
  def testDBCreate(): Unit = {
    val sysClient: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "system", "admin")
    sysClient.addUserDB("panda1", "panda", "panda1")
    sysClient.close()
    val client: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "panda1", "panda")
    val session = client.session()
    session.run("create (a:test{name: 'test', id:1})-[:test]->(b:test);")
    val tx = session.beginTransaction()
    val result: LynxResult = tx.executeQuery("Match c = (n)-[r]-(p) Return n.id, n.name, n, r, c")
    result.show()
    tx.commit()
    tx.close()
    session.close()
    client.shutdown()
  }
}
