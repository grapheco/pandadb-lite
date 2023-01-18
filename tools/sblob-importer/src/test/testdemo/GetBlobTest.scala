import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.blob.MinioCoordinateBlobClient
import org.junit.{Assert, BeforeClass, Test}

object GetBlobTest{
  @BeforeClass
  def init(): Unit = {
    PandaInstanceContext.setMinioEndPoint("http://10.0.82.143:9001,http://10.0.82.145:9001," +
      "http://10.0.82.146:9001,http://10.0.82.147:9001,http://10.0.82.148:9001,")
    PandaInstanceContext.setMinioAccessKey("myminioadmin")
    PandaInstanceContext.setMinioSecretKey("myminioadmin")
    PandaInstanceContext.setMinioBucketName("test-1w-1kb-bucket")
  }
}

class GetBlobTest {

  @Test
  def test():Unit = {
    val coordinateBlobClient = MinioCoordinateBlobClient
    val blobs:Iterator[Blob] = coordinateBlobClient.getBlob(1000000, "prop99")
    blobs.foreach(blob=>{
      val bytes = blob.toBytes()
      println(bytes.mkString(","))
    })
  }
}
