import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.blob.{BlobId, BlobIdGenerator, MinioCoordinateBlobClient, SBlobPointer}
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
    PandaInstanceContext.setMinioEndPoint("http://10.0.82.143:9001,http://10.0.82.145:9001,http://10.0.82.146:9001,http://10.0.82.147:9001,http://10.0.82.148:9001")
    PandaInstanceContext.setMinioAccessKey("myminioadmin")
    PandaInstanceContext.setMinioSecretKey("myminioadmin")
    PandaInstanceContext.setMinioBucketName("bio-blob")
  }

  def testGetBlob(): Unit = {
    println(MinioCoordinateBlobClient.getBlob(1L, BlobId("424174759153733")))
  }

  @Test
  def testImport(): Unit = {
    val cmd =
      """
        |panda-admin-import
        |--db-path=/home/renhao/bio/bio_minio.db
        |--nodes=/data/renhao/bio/bio/import/nodes/node_result1.csv
        |--nodes=/data/renhao/bio/bio/import/nodes/node_result2.csv
        |--nodes=/data/renhao/bio/bio/import/nodes/node_result3.csv
        |--nodes=/data/renhao/bio/bio/import/nodes/node_result4.csv
        |--nodes=/data/renhao/bio/bio/import/nodes/node_result_nuc1.csv
        |--nodes=/data/renhao/bio/bio/import/nodes/node_result_nuc2.csv
        |--nodes=/data/renhao/bio/bio/import/nodes/node_result_nuc3.csv
        |--nodes=/data/renhao/bio/bio/import/nodes/node_result_nuc4.csv
        |--nodes=/data/renhao/bio/bio/import/nodes/node_result_nuc5.csv
        |--nodes=/data/renhao/bio/bio/import/nodes/node_nuc_seq.csv
        |--nodes=/data/renhao/bio/bio/import/nodes/bioproject.csv
        |--nodes=/data/renhao/bio/bio/import/nodes/biosample.csv
        |--nodes=/data/renhao/bio/bio/import/nodes/nuc.csv
        |--nodes=/data/renhao/bio/bio/import/nodes/nuc_seq.csv
        |--nodes=/data/renhao/bio/bio/import/nodes/pubmed.csv
        |--nodes=/data/renhao/bio/bio/import/nodes/taxonomy.csv
        |--relationships=/data/renhao/bio/bio/import/relations/rel0.csv
        |--relationships=/data/renhao/bio/bio/import/relations/rel1.csv
        |--relationships=/data/renhao/bio/bio/import/relations/rel2.csv
        |--relationships=/data/renhao/bio/bio/import/relations/rel3.csv
        |--relationships=/data/renhao/bio/bio/import/relations/rel4.csv
        |--delimeter=灬 --array-delimeter=;
        |""".stripMargin

    val import_cmd_args = cmd.split("\\s+")
    PandaImporter.main(import_cmd_args)
  }
}
