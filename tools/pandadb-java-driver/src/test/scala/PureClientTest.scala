import ClientTest.testConnectionPort
import org.grapheco.lynx.LynxResult
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.client.PandaDBDriver
import org.junit._

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 16:55 2022/4/1
 * @Modified By:
 */

class PureClientTest {

  val testConnectionPort = 7600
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
  def testDBCreateShortcuts(): Unit = {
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

  @Test
  def testDBList(): Unit = {
    val client: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "panda", "panda")
    val ld = client.listDBs()
    println(ld)
    assert(ld.get("default") == "OWN")
//    client.addDB("panda02")
    val ld2 = client.listDBs()
    assert(ld2.get("panda02") == "OWN")
  }

  @Test
  def testDBCreate(): Unit = {
    val client: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "panda", "panda")
    client.useDB("default")
    val session = client.session()
    session.run("match (a:test) return count(a) as cnt").show()
    client.addDB("panda3")
    client.useDB("panda3")
    session.run("match (a:test) return count(a) as cnt").show()
    client.useDB("default")
    session.run("match (a:test) return count(a) as cnt").show()
    session.run("create (a:test{name: 'test'})-[:test]->(b:ok);").show()
    client.useDB("default")
    session.run("match (a:test) return count(a) as cnt").show()
    session.close()
    client.shutdown()
  }

  @Test
  def testUserAdd(): Unit = {
    val sysClient: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "system", "admin" )
    sysClient.addUser("panda3", "test")
    val client: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "panda3", "test")
    client.addDB("testPanda3")
    client.useDB("testPanda3")
  }

  @Test
  def testDBUse(): Unit = {
    val sysClient: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "system", "admin")
//    sysClient.addUser("panda02", "test")
    val client: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "panda", "panda")
    client.useDB("default")
    val session = client.session()
    session.run("match (a:test) return count(a) as cnt").show()
    session.run("create (a:test{name: 'test', id:1})-[:test]->(b:ok);").show()
    session.run("match (a:test) return count(a) as cnt").show()
//    client.addDB("panda02")
    client.useDB("panda02")
    session.run("match (a:test) return count(a) as cnt").show()
    client.useDB("default")
    session.run("match (a:test) return count(a) as cnt").show()
    session.close()
    client.shutdown()
  }

  @Test
  def testSuperUser(): Unit = {
    val sysClient: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "system", "admin")
//    sysClient.addUser("panda5", "test")
    val client: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "panda5", "test")
    client.addDB("default5")
    sysClient.useDB("default5")
    val session = sysClient.session()
    session.run("create (a:test{name: 'test', id:1})-[:test]->(b:ok);").show()
    session.run("match (a:test) return count(a) as cnt").show()
    sysClient.useDB("default")
    session.run("match (a:test) return count(a) as cnt").show()
  }

  @Test
  def testPrivilegeGrantAndRevoke(): Unit = {
    val sysClient: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "system", "admin")
//    sysClient.addUser("panda02", "test")
    sysClient.close()
    val client: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "panda", "panda")
    client.useDB("default")
    val client2: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "panda02", "test")
    client.grantPrivilege("panda02", "default", "RW")
    client2.useDB("default")
    val session = client2.session()
    session.run("match (a:test) return count(a) as cnt").show()
    session.run("create (a:test{name: 'test', id:1})-[:test]->(b:ok);").show()
    session.run("match (a:test) return count(a) as cnt").show()
    client.revokePrivilege("panda02", "default", "RW")
    session.run("create (a:test{name: 'test', id:2})-[:test]->(b:ok);").show()
    session.run("match (a:test) return count(a) as cnt").show()
    client.grantPrivilege("panda02", "default", "R")
    session.run("match (a:test) return count(a) as cnt").show()
  }

  @Test
  def testBackup(): Unit = {
    val client: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "panda", "panda")
    client.useDB("default")
    val session = client.session()
    session.run("match (a:test) return count(a)").show()
    //goto web to backup
//    session.run("create (a:test{name: 'test'})").show()
//    session.run("match (a:test) return count(a)").show()
//    //goto web to restore
//    session.run("match (a:test) return a").show()
  }
}
