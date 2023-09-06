import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.sblob.importer.SBlobImporter
import org.junit.{Before, Test}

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
  def generaterSblob(bucketName:String,nodeNum:String): Unit ={
//    PandaInstanceContext.setMinioEndPoint("http://10.0.82.143:9001,http://10.0.82.145:9001,http://10.0.82.146:9001,http://10.0.82.147:9001,http://10.0.82.148:9001")
    PandaInstanceContext.setMinioEndPoint("http://10.0.82.143:9001")
    PandaInstanceContext.setMinioAccessKey("myminioadmin")
    PandaInstanceContext.setMinioSecretKey("myminioadmin")
    PandaInstanceContext.setMinioBucketName(bucketName)
    val cmd =
      s"""
        |--end-point=http://10.0.82.143:9001
        |--access-key=myminioadmin
        |--secret-key=myminioadmin
        |--bucket-name=detect-bucket
        |--blob-size=1
        |--blob-unit=KB
        |--auto-generate=true
        |--start-node-id=1
        |--total-node-num=$nodeNum
        |-server-num=5
        |--server-seq=1
        |""".stripMargin
    val import_cmd_args = cmd.split("\\s+")
    import_cmd_args.foreach(println)
    SBlobImporter.main(import_cmd_args)
  }

}
