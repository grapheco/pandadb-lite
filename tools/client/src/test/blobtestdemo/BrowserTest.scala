import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.composite.LynxList
import org.grapheco.lynx.types.property.LynxString
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.client.PandaDBDriver
import org.grapheco.pandadb.test.TestUtils
import org.junit.{After, Assert, Test}

/**
 * @Author: tianyao
 * @Description: TODO
 * @Date: 2023/3/2 11:32
 * @Modified By:
 */
object BrowserTest{
  PandaInstanceContext.setAIPMClientIP("10.0.82.148:8283")
  PandaInstanceContext.setMinioEndPoint("http://10.0.82.148:9003")
  PandaInstanceContext.setMinioAccessKey("myminioadmin")
  PandaInstanceContext.setMinioSecretKey("myminioadmin")
  PandaInstanceContext.setMinioBucketName("browser-bucket")
}
class BrowserTest {
  val client: PandaDBDriver = new PandaDBDriver("10.0.82.148", 7602)

  @Test
  def test(): Unit = {
    val re: Iterator[Map[String, LynxValue]] = client.query("Match (p:person) where id(p) = 219791209300010 return p.gender")
    val head = re.next().get("p.gender").get.asInstanceOf[LynxString].v
    println(head)
//    val iter: Iterator[Map[String, LynxValue]] = client.query("Match(n2) Return n2;")
//    iter.foreach(next => println(next.mkString))
  }

  @Test
  def test1():Unit = {
    val re: Iterator[Map[String, LynxValue]] = client.query("Match (p1:person)-[:knows]->(p2:person) where id(p1) = 219791209300010 return p2.gender")
    val head = re.next().get("p2.gender").get.asInstanceOf[LynxString].v
    println(head)
  }

  /**
   * provide a nodeId,get person's plateNum
   */
  @Test
  def test2(): Unit = {
    val re: Iterator[Map[String, LynxValue]] = client.query("Match (p1:person)-[:knows]->(p2:person) where id(p1) = 219791209300010 return p2.car->plateNum as plateNum;")
    val head = re.next().get("plateNum").get.asInstanceOf[LynxList].v.head.asInstanceOf[LynxString].v
    println(head)
  }

  /**
   * 2.provide a car plate,get the owner's friends
   * //      "WHERE p1.car->plateNum=Blob.fromFile('/data/ty/browser-demo/images/Cars4.png')->plateNum " +
   *
   *  p2.firstName as firstName, p2.lastName as lastName, p2.gender as gender, p2.birthday as birthday
   */
  @Test
  def test3():Unit ={
    val re = client.query("Match (p1:person)-[:knows]->(p2:person) WHERE p1.car->plateNum = Blob.fromFile('/data/ty/browser-demo/images/Cars315.png')->plateNum " +
      "RETURN distinct p2.firstName as firstName, p2.lastName as lastName, p2.gender as gender, p2.birthday as birthday;")
    re.toList.foreach{
      item=>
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
  def test4():Unit = {
    val re  = client.query("Match (p:person) " +
      "WHERE p.photo->extractFaceFeature ~: Blob.fromFile('/data/ty/browser-demo/images/1 (100).jpg')->extractFaceFeature " +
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
   * 3.provide a person's photo,get people he can knows through his friends
   *
   */
    @Test
    def test5():Unit = {
      val re = client.query("Match (p1:person)-[:knows*2]->(p2:person) " +
        "WHERE p1.photo->extractFaceFeature ~: Blob.fromFile('/data/ty/browser-demo/images/1 (100).jpg')->extractFaceFeature " +
        "RETURN distinct p2.firstName as firstName, p2.lastName as lastName, p2.gender as gender, p2.birthday as birthday")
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
