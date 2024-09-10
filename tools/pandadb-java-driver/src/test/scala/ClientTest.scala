import ClientTest.testConnectionPort
import io.jsonwebtoken.{Jwts, SignatureAlgorithm}
import org.grapheco.lynx.LynxResult
import org.grapheco.pandadb.{AuthConstants, GraphDataBaseBuilder}
import org.grapheco.pandadb.client.PandaDBDriver
import org.grapheco.pandadb.facade.GraphDatabaseService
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
  val testConnectionPort = 7700
  val dbPath: String = s"${TestUtils.getModuleRootPath}/testSpace/testBase"
  val db: GraphDatabaseService = GraphDataBaseBuilder.newEmbeddedDatabase(dbPath)
  val server: PandaDBServer = new PandaDBServer(testConnectionPort, db)
  @BeforeClass
  def init(): Unit = {
    //start the server
    Future{server.start()}
  }

  @AfterClass
  def after(): Unit = {
    server.shutdown
    val dbFile: File = new File(dbPath)
    if(dbFile.exists()) TestUtils.checkAndDeleteFolder(dbPath)
  }
}
class ClientTest {

  @Test
  def test(): Unit = {
    val jwtToken = Jwts.builder.setSubject("AuthClient").signWith(SignatureAlgorithm.HS256, AuthConstants.JWT_SIGNING_KEY).compact
    val client: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, jwtToken)
    val session = client.session()
    session.run("create (a:DB{name: 'panda1', id:1})-[:use]->(b:RocksDB1);")
    session.run("create (a:DB{name: 'panda2', id:2})-[:use]->(b:RocksDB2);")
    val tx = session.beginTransaction()
    val result: LynxResult = tx.executeQuery("Match c = (n)-[r]-(p) Return n.id, n.name, n, r, c")
    result.show()
    tx.commit()
    tx.close()
    session.close()
    client.shutdown()
  }

  @Test
  def testErrorToken(): Unit = {
    val errorToken = "none"
    val client: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, errorToken)
    val session = client.session()
    session.run("create (a:DB{name: 'panda1', id:1})-[:use]->(b:RocksDB1);")
    session.run("create (a:DB{name: 'panda2', id:2})-[:use]->(b:RocksDB2);")
    val tx = session.beginTransaction()
    val result: LynxResult = tx.executeQuery("Match c = (n)-[r]-(p) Return n.id, n.name, n, r, c")
    result.show()
    tx.commit()
    tx.close()
    session.close()
    client.shutdown()
  }

}
