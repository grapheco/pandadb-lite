import ClientTest.testConnectionPort
import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.composite.LynxList
import org.grapheco.lynx.types.property.{LynxInteger, LynxString}
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.client.PandaDBDriver
import org.grapheco.pandadb.server.PandaDBServer
import org.junit.{After, AfterClass, BeforeClass, Test}

import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.Future

/**
 * @Author: tianyao
 * @Description: TODO
 * @Date: 2023/3/2 11:32
 * @Modified By:
 */
object LocalBrowserTest{
  val dbPath = s"D:/pandadb/graph.db"
  val server: PandaDBServer = new PandaDBServer(testConnectionPort, dbPath)
  PandaInstanceContext.setAIPMClientIP("10.0.82.148:8283")
  PandaInstanceContext.setMinioEndPoint("http://10.0.82.148:9001")
  PandaInstanceContext.setMinioAccessKey("myminioadmin")
  PandaInstanceContext.setMinioSecretKey("myminioadmin")
  PandaInstanceContext.setMinioBucketName("tt-bucket")

  @BeforeClass
  def init(): Unit = {
    //start the server
    Future {
      server.start()
    }
  }

  @AfterClass
  def after(): Unit = {
    server.shutdown
  }
}
class LocalBrowserTest {
  val client: PandaDBDriver = new PandaDBDriver("127.0.0.1", testConnectionPort)

  @Test
  def test(): Unit = {
    val re: Iterator[Map[String, LynxValue]] = client.query("Match (p:person) where id(p) = 219791209300010 return p.gender,p.firstName")
    val head = re.next().get("p.firstName").get.asInstanceOf[LynxString].v
    println(head)
//    val iter: Iterator[Map[String, LynxValue]] = client.query("Match(n2) Return n2;")
//    iter.foreach(next => println(next.mkString))
  }

  @Test
  def test1(): Unit = {
    val re: Iterator[Map[String, LynxValue]] = client.query("Match (p1:person) where id(p1) = 219791209300010 return p1.car->plateNum as plateNum;")
    val head = re.next().get("plateNum").get.asInstanceOf[LynxList].v.head.asInstanceOf[LynxString].v
    println(head)
  }

  @Test
  def test2():Unit = {
    val re: Iterator[Map[String, LynxValue]] = client.query("Match (p1:person) WHERE p1.car->plateNum = Blob.fromFile('D:/testfile/person/car/Cars318.png')->plateNum return id(p1)")
    val reList:List[Map[String,LynxValue] ]= re.toList
    println(reList.size)
    val head = reList.head.get("id(p1)").get.asInstanceOf[LynxInteger].v
    println(head)
  }

  /**
   * 1.provide a photo,get the person's information
   * Match（p:person）WHERE p.photo->extractFaceFeature~:Blob.fromUrl()->extractFaceFeature
   * Return p.firstName as firstName, p.lastName as lastName, p.gender as gender, p.birthday as birthday
   */
  @Test
  def test3(): Unit = {
    val re = client.query("Match (p:person) " +
      "WHERE p.photo->extractFaceFeature ~: Blob.fromFile('D:/testfile/person/photo/1 (135).jpg')->extractFaceFeature " +
      "Return p.firstName as firstName, p.lastName as lastName, p.gender as gender, p.birthday as birthday")
    re.toList.foreach {
      item =>
        println(s"firstName:${item("firstName").asInstanceOf[LynxString].value}")
        println(s"lastName:${item("lastName").asInstanceOf[LynxString].value}")
        println(s"gender:${item("gender").asInstanceOf[LynxString].value}")
        println(s"birthday:${item("birthday").asInstanceOf[LynxString].value}")
    }
  }

  /**
   * 1.provide a photo,get the person's information
   * Match（p:person）WHERE p.photo->extractFaceFeature~:Blob.fromUrl()->extractFaceFeature
   * Return p.firstName as firstName, p.lastName as lastName, p.gender as gender, p.birthday as birthday
   */
  @Test
  def test4(): Unit = {
    val re = client.query("Match (p:person) " +
      "WHERE p.photo->extractFaceFeature ~: Blob.fromFile('D:/testfile/person/photo/1 (100).jpg')->extractFaceFeature " +
      "Return p.firstName as firstName, p.lastName as lastName, p.gender as gender, p.birthday as birthday")
    re.toList.foreach {
      item =>
        println(s"firstName:${item("firstName").asInstanceOf[LynxString].value}")
        println(s"lastName:${item("lastName").asInstanceOf[LynxString].value}")
        println(s"gender:${item("gender").asInstanceOf[LynxString].value}")
        println(s"birthday:${item("birthday").asInstanceOf[LynxString].value}")
    }
  }


  @After
  def shutdown(): Unit = {
    client.shutdown()
  }
}
