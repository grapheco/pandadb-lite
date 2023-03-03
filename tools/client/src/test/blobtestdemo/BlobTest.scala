import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.composite.LynxList
import org.grapheco.lynx.types.property.LynxString
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.client.PandaDBDriver
import org.grapheco.pandadb.test.TestUtils
import org.junit._

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 16:55 2022/4/1
 * @Modified By:
 */

object BlobTest {
  PandaInstanceContext.setAIPMClientIP("10.0.82.148:8283")
  PandaInstanceContext.setMinioEndPoint("http://10.0.82.143:9001,http://10.0.82.145:9001," +
    "http://10.0.82.146:9001,http://10.0.82.147:9001,http://10.0.82.148:9001,")
  PandaInstanceContext.setMinioAccessKey("myminioadmin")
  PandaInstanceContext.setMinioSecretKey("myminioadmin")
  PandaInstanceContext.setMinioBucketName("detect-bucket")
}
class BlobTest {

  val client: PandaDBDriver = new PandaDBDriver("10.0.82.144", 7601)

  @Test
  def plateNumTest(): Unit = {
    val v: Map[String, LynxValue] = client.query("Match(n:car) where id(n)=11 Return n.photo->plateNum;").next()
    val actualPlateNum = v.get("n.photo->plateNum").get.asInstanceOf[LynxList].value.head.asInstanceOf[LynxString].value
    Assert.assertEquals("苏E730V7", actualPlateNum)
  }

  @Test
  def objectDetectTest():Unit = {
    val v: Map[String, LynxValue] = client.query("Match(n:fruit) where id(n)=21 Return n.photo->objectName as imageClassification;").next()
    val fruit = v.get("imageClassification").get.asInstanceOf[LynxList].value.head.asInstanceOf[LynxString].value
    Assert.assertEquals("banana", fruit)
  }

  @After
  def shutdown():Unit = {
    client.shutdown()
  }

}
