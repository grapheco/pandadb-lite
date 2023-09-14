import org.apache.commons.io.FileUtils
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.importer.PandaImporter
import org.grapheco.pandadb.store.meta.{DBNameMap, StatisticsStoreAPI}
import org.grapheco.pandadb.store.node.NodeStoreAPI
import org.grapheco.pandadb.store.relationship.RelationshipStoreAPI
import org.grapheco.pandadb.store.storage.RocksDBStorage
import org.junit.{After, Assert, Before, Test}

import java.io.File

/**
 * @program: PandaDB-Embedded
 * @description:
 * @author: LiamGao
 * @create: 2022-03-17 17:30
 */
class LocalTestImporterWithBlob {
  def getRootPath = System.getProperty("user.dir")
  val _dbPath = s"D:/pandadb/graph.db"
//  PandaInstanceContext.setMinioEndPoint("http://10.0.82.148:9001")
//  PandaInstanceContext.setMinioAccessKey("myminioadmin")
//  PandaInstanceContext.setMinioSecretKey("myminioadmin")
//  PandaInstanceContext.setMinioBucketName("tt-bucket")

  @Before
  def init(): Unit ={
    val f = new File(_dbPath)
    if (f.exists()) FileUtils.deleteDirectory(f)
  }

  @After
  def clean(): Unit ={
//    nodeStore.close()
//    relationshipStore.close()
//    statistics.close()
//    val f = new File(_dbPath)
//    if (f.exists()) FileUtils.deleteDirectory(f)
  }


  @Test
  def testImportData(): Unit ={
    var script = Array(s"--db-path=${_dbPath}", s"--delimeter=|", s"--array-delimeter=;")
    val personDataPath = "--nodes=" + "D:\\testfile\\person\\person1.csv"
    val relationshipDataPath = "--relationships=" + "D:\\testfile\\person\\person_knows_person-output.csv"
//    val relationDataPath = "--relationships=" + getClass.getResource("relationships/comment_hasCreator_person.csv").getPath
    script = script ++ Array(personDataPath,relationshipDataPath)

    PandaImporter.main(script)
  }
}
