import org.grapheco.pandadb.sblob.importer.SBlobImporter
import org.junit.Test

/**
 * @Author: tianyao
 * @Description: TODO
 * @Date: 2023/2/23 15:58
 * @Modified By:
 */
class SBlobImporterTest {

  @Test
  def test():Unit = {
    val args = Array("--end-point=http://10.0.82.145:9001",
      "--access-key=myminioadmin", "--secret-key=myminioadmin", "--bucket-name=detect-bucket",
      "--server-num=5", "--server-seq=1", "--nodes=D:/testfile/nodes/car.csv",
      "--delimeter=|", "--array-delimeter=;")
    SBlobImporter.main(args)
  }

}
