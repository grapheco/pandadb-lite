import org.apache.commons.io.FileUtils
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.importer.PandaImporter
import org.grapheco.pandadb.store.blob.BlobStoreAPI
import org.grapheco.pandadb.store.meta.{DBNameMap, StatisticsStoreAPI}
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
  var statistics:StatisticsStoreAPI = _

  @Before
  def init(): Unit ={
    val f = new File(_dbPath)
    if (f.exists()) FileUtils.deleteDirectory(f)
  }

  @After
  def clean(): Unit ={
    nodeStore.close()
    relationshipStore.close()
    statistics.close()
    val f = new File(_dbPath)
    if (f.exists()) FileUtils.deleteDirectory(f)
  }


  @Test
  def testImportData(): Unit ={
    var script = Array(s"--db-path=${_dbPath}", s"--delimeter=|", s"--array-delimeter=;")
    val commentDataPath = "--nodes=" + getClass.getResource("nodes/comment.csv").getPath
    val personDataPath = "--nodes=" + getClass.getResource("nodes/person.csv").getPath
    val relationDataPath = "--relationships=" + getClass.getResource("relationships/comment_hasCreator_person.csv").getPath
    script = script ++ Array(commentDataPath,personDataPath,relationDataPath)

    PandaImporter.main(script)

    val unstructuredDB = RocksDBStorage.getDB(s"${_dbPath}/${DBNameMap.unstructuredDB}")
    val nodeMetaDB = RocksDBStorage.getDB(s"${_dbPath}/${DBNameMap.nodeMetaDB}")
    nodeStore = new NodeStoreAPI(s"${_dbPath}/${DBNameMap.nodeDB}", "default",
      s"${_dbPath}/${DBNameMap.nodeLabelDB}", "default", nodeMetaDB, new BlobStoreAPI(unstructuredDB))
    Assert.assertEquals(860, nodeStore.allNodes().size)

    val relationMetaDB = RocksDBStorage.getDB(s"${_dbPath}/${DBNameMap.relationMetaDB}")
    relationshipStore = new RelationshipStoreAPI(s"${_dbPath}/${DBNameMap.relationDB}", "default",
      s"${_dbPath}/${DBNameMap.inRelationDB}", "default", s"${_dbPath}/${DBNameMap.outRelationDB}", "default",
      s"${_dbPath}/${DBNameMap.relationLabelDB}", "default", relationMetaDB, new BlobStoreAPI(unstructuredDB))
    Assert.assertEquals(819, relationshipStore.allRelations().size)

    val statisticsDB = RocksDBStorage.getDB(s"${_dbPath}/${DBNameMap.statisticsDB}")
    statistics = new StatisticsStoreAPI(statisticsDB,nodeStore, relationshipStore)
    statistics.init()
    Assert.assertEquals(860,statistics.nodeCount)
    Assert.assertEquals(819,statistics.relationCount)

    // meta test
    val node = nodeStore.getNodeById(1L).get
    Assert.assertEquals("801030792151558", node.properties.get(nodeStore.getPropertyKeyId("id").get).get)
    val labelId = nodeStore.getLabelId("comment").get
    val propId0 = nodeStore.getPropertyKeyId("id").get
    val propId1 = nodeStore.getPropertyKeyId("locationIP").get
    val propId2 = nodeStore.getPropertyKeyId("browserUsed").get
    val propId3 = nodeStore.getPropertyKeyId("content").get
    val propId4 = nodeStore.getPropertyKeyId("length").get
    val propId5 = nodeStore.getPropertyKeyId("creationDate").get
    Assert.assertTrue(node.labelIds.sameElements(Array(labelId)))
    Assert.assertTrue(node.properties.keySet == Set(propId0, propId1, propId2, propId3, propId4, propId5))
    Assert.assertEquals(statistics.getNodeLabelCount(labelId).get,nodeStore.getNodeIdsByLabel(labelId).size)

    val r1 = relationshipStore.getRelationById(1L).get
    val rTypeId = relationshipStore.getRelationTypeId("hasCreator").get
    val rPropId = relationshipStore.getPropertyKeyId("creationDate").get
    Assert.assertTrue(rTypeId == r1.typeId)
    Assert.assertTrue(r1.properties.keySet == Set(rPropId))
    Assert.assertEquals(1L, r1.from)
    val nodeFrom = nodeStore.getNodeById(1L).get
    Assert.assertEquals("801030792151558", nodeFrom.properties.get(nodeStore.getPropertyKeyId("id").get).get)
    Assert.assertEquals(825L, r1.to)
    val nodeTo = nodeStore.getNodeById(825L).get
    Assert.assertEquals("200000000000016", nodeTo.properties.get(nodeStore.getPropertyKeyId("id").get).get)
    Assert.assertEquals(statistics.getRelationTypeCount(rTypeId).get,relationshipStore.getRelationIdsByRelationType(rTypeId).size)
  }
}
