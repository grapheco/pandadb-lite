import org.apache.commons.io.FileUtils
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.importer.PandaImporter
import org.grapheco.pandadb.store.meta.{DBNameMap, Statistics}
import org.grapheco.pandadb.store.node.NodeStoreAPI
import org.grapheco.pandadb.store.relationship.RelationshipStoreAPI
import org.grapheco.pandadb.store.storage.{KeyValueDB, RocksDBStorage}
import org.junit.{After, Assert, Before, Test}

import java.io.File

/**
 * @program: PandaDB-Embedded
 * @description:
 * @author: LiamGao
 * @create: 2022-03-17 17:30
 */
class TestImporter {
  def getRootPath = System.getProperty("user.dir")
  val _dbPath = s"${getRootPath}/testImporter/test.db"

  var nodeStore: NodeStoreAPI = _
  var relationshipStore: RelationshipStoreAPI = _
  var statistics:Statistics = _

  @Before
  def init(): Unit ={
    val f = new File(_dbPath)
    if (f.exists()) FileUtils.deleteDirectory(f)
    PandaInstanceContext.setMinioEndPoint("http://10.0.82.143:9001,http://10.0.82.145:9001,http://10.0.82.146:9001,http://10.0.82.147:9001,http://10.0.82.148:9001")
    PandaInstanceContext.setMinioAccessKey("myminioadmin")
    PandaInstanceContext.setMinioSecretKey("myminioadmin")
    PandaInstanceContext.setMinioBucketName("test-bucket")
    PandaInstanceContext.setBlobESHostName("10.0.82.141")
    PandaInstanceContext.setBlobESPort(9200)
  }

  @After
  def clean(): Unit ={
//    nodeStore.close()
//    relationshipStore.close()
//    statistics.close()
    val f = new File(_dbPath)
    if (f.exists()) FileUtils.deleteDirectory(f)
  }


  @Test
  def testImportData(): Unit ={
    var script = Array(s"--db-path=${_dbPath}", s"--delimeter=|", s"--array-delimeter=;")
    val commentDataPath = "--nodes=" + "D:/picture/csv/nodes/comment.csv"
//    val commentDataPath = "--nodes=" + getClass.getResource("nodes/comment.csv").getPath
//    val personDataPath = "--nodes=" + getClass.getResource("nodes/person.csv").getPath
//    val relationDataPath = "--relationships=" + getClass.getResource("relationships/comment_hasCreator_person.csv").getPath
    script = script ++ Array(commentDataPath)

    PandaImporter.main(script)

//    val nodeMetaDB = RocksDBStorage.getDB(s"${_dbPath}/${DBNameMap.nodeMetaDB}")
//    nodeStore = new NodeStoreAPI(s"${_dbPath}/${DBNameMap.nodeDB}", "default",
//      s"${_dbPath}/${DBNameMap.nodeLabelDB}", "default", nodeMetaDB)
//    Assert.assertEquals(860, nodeStore.allNodes().size)
//
//    val relationMetaDB = RocksDBStorage.getDB(s"${_dbPath}/${DBNameMap.relationMetaDB}")
//    relationshipStore = new RelationshipStoreAPI(s"${_dbPath}/${DBNameMap.relationDB}", "default",
//      s"${_dbPath}/${DBNameMap.inRelationDB}", "default", s"${_dbPath}/${DBNameMap.outRelationDB}", "default",
//      s"${_dbPath}/${DBNameMap.relationLabelDB}", "default", relationMetaDB)
//    Assert.assertEquals(819, relationshipStore.allRelations().size)
//
//    val statisticsDB = RocksDBStorage.getDB(s"${_dbPath}/${DBNameMap.statisticsDB}")
//    statistics = new Statistics(statisticsDB,nodeStore, relationshipStore)
//    statistics.init()
//    Assert.assertEquals(860,statistics.nodeCount)
//    Assert.assertEquals(819,statistics.relationCount)
//
//    // meta test
//    val node = nodeStore.getNodeById(801030792151560L).get
//    val labelId = nodeStore.getLabelId("comment").get
//    val propId0 = nodeStore.getPropertyKeyId("id").get
//    val propId1 = nodeStore.getPropertyKeyId("locationIP").get
//    val propId2 = nodeStore.getPropertyKeyId("browserUsed").get
//    val propId3 = nodeStore.getPropertyKeyId("content").get
//    val propId4 = nodeStore.getPropertyKeyId("length").get
//    val propId5 = nodeStore.getPropertyKeyId("creationDate").get
//    Assert.assertTrue(node.labelIds.sameElements(Array(labelId)))
//    Assert.assertTrue(node.properties.keySet == Set(propId0, propId1, propId2, propId3, propId4, propId5))
//    Assert.assertEquals(statistics.getNodeLabelCount(labelId).get,nodeStore.getNodeIdsByLabel(labelId).size)
//
//    val r1 = relationshipStore.getRelationById(1961).get
//    val rTypeId = relationshipStore.getRelationTypeId("hasCreator").get
//    val rPropId = relationshipStore.getPropertyKeyId("creationDate").get
//    Assert.assertTrue(rTypeId == r1.typeId)
//    Assert.assertTrue(r1.properties.keySet == Set(rPropId))
//    Assert.assertEquals(801030792151558L, r1.from)
//    Assert.assertEquals(200000000000016L, r1.to)
//    Assert.assertEquals(statistics.getRelationTypeCount(rTypeId).get,relationshipStore.getRelationIdsByRelationType(rTypeId).size)
  }
}
