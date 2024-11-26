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
  def Usecase406 (): Unit = {
    val client: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "panda", "panda")
    client.useDB("default")
    //2）	开启事务A向表中插入1000条边数据
    var tx = client.session().beginTransaction()
    Range(0, 1000).foreach{ id =>
      val newId = 10000000+id+1
      tx.executeQuery(s"match (s:Person), (t:Organisation) create (s)-[:r{id: $newId}]->(t)")
    }
    tx.commit()
    tx.close()
  }



  @Test
  def Usecase406_3 (): Unit = {
    val client: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "panda", "panda")
    client.useDB("default")
    //3）	开启事务B向表中插入1000条边数据，不commit，执行第二次增量备份，记为时刻T3；
    var tx = client.session().beginTransaction()
    Range(0, 1000).foreach{ id =>
      val newId = 100001000+id+1
      tx.executeQuery(s"match (s:Person), (t:Organisation) create (s)-[:t3{id: $newId}]->(t)")
    }
  }

  @Test
  def Usecase406_4 (): Unit = {
    val client: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "panda", "panda")
    client.useDB("default")
    //4）	开启事务c向表中插入1000条边数据，并commit，执行第三次增量备份，记为时刻T4；
    var tx = client.session().beginTransaction()
    Range(0, 1000).foreach{ id =>
      val newId = 100002000+id+1
      tx.executeQuery(s"match (s:Person), (t:Organisation) create (s)-[:t4{id: $newId}]->(t)")
    }
    tx.commit()
    tx.close()
  }


  @Test
  def Usecase406_6 (): Unit = {
    val client: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "panda", "panda")
    client.useDB("default")
    //6）	数据恢复到时刻T3；边数据为10001000；
    client.session().run("call db.schema.statics").show()
  }


  @Test
  def Usecase501(): Unit = {
    val client: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "panda", "panda")//default db user
    client.addDB("db1test3")//1）	创建名为“DB1”的图数据库实例
    val session1 = client.session()
    client.useDB("db1test3")
    session1.run("Match (a: test) return a").show()
    session1.run("create (a:test{name: 'test', id:1})-[:test]->(b:test);")//增加测试数据
    val sysClient: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "system", "admin")
    sysClient.addUser("UserAtest3", "pwdtest")//2）	创建用户UserA，添加DB1查询权限，并将UserA登录的IP地址置于IP白名单中；
    client.grantPrivilege("UserAtest3", "db1test3", "R")//R是只读查询权限
    val clientUserA: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "UserAtest3", "pwdtest")//3）	UserA的用户使用口令或证书方式登录图数据库；
    val session = clientUserA.session()
    session.run("Match (a: test) return a").show()//4）	UserA的用户执行查询操作；
    session.close()
    clientUserA.shutdown()//5）	UserA执行登出操作；
  }


  @Test
  def Usecase501Part2(): Unit = {
    val clientUserA: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "UserAtest3", "pwdtest")//8）	UserA使用口令或证书方式登录图数据库；
  }

  @Test
  def Usecase501Part3(): Unit = {
    val clientUserB: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "UserB", "errorpwd") //9）	“UserB”为非法用户，使用口令或证书方式登录图数据库。
  }


  @Test
  def Usecase502 (): Unit = {
    val userAClient: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "system", "admin")//系统内置了具有管理员最高权限的用户UserA；
    userAClient.addDB("DB1")//1）创建名为“DB1”和“DB2”的图数据库实例
    userAClient.addDB("DB2")
    userAClient.addUser("UserB", "test")
    userAClient.grantPrivilege("UserB", "DB1", "RW")//3）创建用户UserB，对DB1有读写权限；
    userAClient.addUser("UserC", "test")
    userAClient.grantPrivilege("UserC", "DB1", "R")//4）创建用户UserC，对DB1仅有读权限；
    userAClient.addUser("UserD", "test")
    userAClient.grantPrivilege("UserD", "DB2", "RW")//5）创建用户UserD，对DB2有读写权限；
  }

  @Test
  def Usecase502Part2 (): Unit = {
    val userBClient: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "UserB", "test")
    userBClient.useDB("DB1")
    userBClient.session().run("create (n: test3)").show()//6）UserB对DB1执行写操作；
    val userCClient: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "UserC", "test")
    userCClient.session().run("match (n: test3) return n").show()//7）UserC对DB1执行读操作；
  }

  @Test
  def Usecase502_8 (): Unit = {
    val userCClient: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "UserC", "test")
    userCClient.session().run("create (n: test)").show()//8）UserC对DB1执行写操作；
  }

  @Test
  def Usecase502_9 (): Unit = {
    val userdClient: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "UserD", "test")
    userdClient.useDB("DB1")
    userdClient.session().run("match (n: test)").show()//9）UserD对DB1执行读操作；
  }

  @Test
  def Usecase502_10_11_12 (): Unit = {
    val userdClient: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "UserD", "test")
    userdClient.useDB("DB2")
    userdClient.session().run("create (n: test10)").show()//
    userdClient.session().run("match (n: test10)").show()//10）UserD对DB2执行读操作；
    val userAClient: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "system", "admin")//系统内置了具有管理员最高权限的用户UserA；
    userAClient.grantPrivilege("UserD", "DB1", "R")
    userAClient.revokePrivilege("UserD", "DB2", "RW")//11）登陆UserA，授予UserD对DB1的读权限，撤销UserD对DB2的读写权限；
    userdClient.useDB("DB1")
    userdClient.session().run("match (n)").show()// 12）UserD对DB1执行读操作；
  }

  @Test
  def Usecase502_13 (): Unit = {
    val userdClient: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "UserD", "test")
    userdClient.useDB("DB2")
    userdClient.session().run("match (n: test10)").show()//13）UserD对DB2执行读操作；
  }

  @Test
  def Usecase503_pre (): Unit = {
    val userCClient: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "system", "admin")//系统内置了具有管理员最高权限的用户；
    userCClient.addDB("DB1")//2）创建名为“DB1”和“DB2”的图数据库实例
    userCClient.addDB("DB2")
    userCClient.addUser("UserA", "test")
    userCClient.grantPrivilege("UserA", "DB1", "RW")//3）创建用户UserA，对DB1有读写权限；
    userCClient.addUser("UserB", "test")
    userCClient.grantPrivilege("UserB", "DB2", "R")//4）创建用户UserB，对DB2有只读权限；
  }

  @Test
  def Usecase503_2_3_4 (): Unit = {
    val userAClient: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "UserA", "test") //1）UserA登入图数据库；
    userAClient.useDB("DB1")
    userAClient.session().run("match (n: test10)").show() //2）UserA对DB1进行读操作（成功）；
    userAClient.session().run("create (n: test10)").show() //3）UserA对DB1进行写操作（成功）；
    userAClient.useDB("DB2")
    userAClient.session().run("match (n: test10)").show() //4）UserA对DB2进行读操作（失败）
  }


  @Test
  def Usecase503_5_6_7_8 (): Unit = {
    val userAClient: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "UserA", "test") //1）UserA登入图数据库；
    userAClient.close()//5）UserA登出图数据库；
    val userBClient: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "UserB", "test") //6）UserB登入图数据库；
    userBClient.useDB("DB2")
    userBClient.session().run("match (n: test10)").show() //7）UserB对DB1进行读操作（成功）；
    userBClient.session().run("create (n: test10)").show() //8）UserB对DB1进行写操作（失败）；
  }

  @Test
  def Usecase503_9_10 (): Unit = {
    val userBClient: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "UserB", "test")
    userBClient.close()//9）UserB登出图数据库；
    val userCClient: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort, "panda", "panda") //10）UserC登入图数据库；(panda是默认用户代表userc)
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
