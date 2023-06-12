import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.blob.{BlobId, MinioCoordinateBlobClient, SBlobPointer}
import org.grapheco.pandadb.importer.PandaImporter
import org.junit.{Before, Test}

/**
 * @Author renhao
 * @Description:
 * @Data 2023/6/9 16:30
 * @Modified By:
 */
class TestSblobDataImport {

  @Before
  def init(): Unit = {
    PandaInstanceContext.setMinioEndPoint("http://10.0.82.143:9001")
    PandaInstanceContext.setMinioAccessKey("myminioadmin")
    PandaInstanceContext.setMinioSecretKey("myminioadmin")
    PandaInstanceContext.setMinioBucketName("flickr30k-bucker1")
  }

  def testGetBlob(): Unit = {
    println(MinioCoordinateBlobClient.getBlob(1L, BlobId("424174759153733")))
  }

  @Test
  def testImport(): Unit = {

    val cmd =
      """
        |panda-admin-import
        |--db-path=/Users/renhao/Downloads/flick_blob1.db
        |--nodes=/Users/renhao/Downloads/csvImport/nodes/tom.csv
        |--nodes=/Users/renhao/Downloads/csvImport/nodes/jack.csv
        |--relationships=/Users/renhao/Downloads/csvImport/relations/rels.csv
        |--delimeter=|
        |--array-delimeter=;
        |""".stripMargin
    val import_cmd_args = cmd.split("\\s+")

    PandaImporter.main(import_cmd_args)
  }
}
