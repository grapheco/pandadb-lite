import BlobTest.{_dbPath, nodeMetaDB, nodeStore, relationMetaDB, relationshipStore}
import org.apache.commons.io.FileUtils
import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.blob.BlobPointer
import org.grapheco.pandadb.store.meta.DBNameMap
import org.grapheco.pandadb.store.node.NodeStoreAPI
import org.grapheco.pandadb.store.relationship.RelationshipStoreAPI
import org.grapheco.pandadb.store.storage.{KeyValueDB, RocksDBStorage}
import org.grapheco.pandadb.test.TestUtils
import org.junit.{AfterClass, Assert, BeforeClass, Test}

import java.io.File


object BlobTest {
  val _dbPath: String = s"${TestUtils.getModuleRootPath}/testOutput/blobTest"
  var nodeMetaDB: KeyValueDB = _
  var nodeStore: NodeStoreAPI = _
  var relationMetaDB: KeyValueDB = _
  var relationshipStore: RelationshipStoreAPI = _

  @BeforeClass
  def init(): Unit = {
    val file = new File(_dbPath)
    if (file.exists()) FileUtils.deleteDirectory(file)
//    PandaInstanceContext.setMinioEndPoint("http://49.232.48.155:9000")
//    PandaInstanceContext.setMinioAccessKey("admin")
//    PandaInstanceContext.setMinioSecretKey("admin123456")
//    PandaInstanceContext.setMinioBucketName("test-bucket")
//    PandaInstanceContext.setBlobESHostName("10.0.82.141")
//    PandaInstanceContext.setBlobESPort(9200)
  }

  @AfterClass
  def clean(): Unit = {
    nodeStore.close()
    relationshipStore.close()
    val file = new File(_dbPath)
    if (file.exists()) FileUtils.deleteDirectory(file)
  }
}

class BlobTest {

  nodeMetaDB = RocksDBStorage.getDB(s"${_dbPath}/${DBNameMap.nodeMetaDB}")
  nodeStore = new NodeStoreAPI(s"${_dbPath}/${DBNameMap.nodeDB}", "default",
    s"${_dbPath}/${DBNameMap.nodeLabelDB}", "default", nodeMetaDB)
  relationMetaDB = RocksDBStorage.getDB(s"${_dbPath}/${DBNameMap.relationMetaDB}")
  relationshipStore = new RelationshipStoreAPI(s"${_dbPath}/${DBNameMap.relationDB}", "default",
    s"${_dbPath}/${DBNameMap.inRelationDB}", "default", s"${_dbPath}/${DBNameMap.outRelationDB}", "default",
    s"${_dbPath}/${DBNameMap.relationLabelDB}", "default", relationMetaDB)

  @Test
  def test(): Unit = {
    //node addnode nodeSetProperty nodeRemoveProperty deleteNode
    val propId1: Int = 100
    val nodeId1: Long = 1L
    val blob1 = Blob.fromFile(new File(s"${TestUtils.getModuleRootPath}/src/test/testInput/car1.jpg"))
    nodeStore.addNode(nodeId1, Array(1), Map(propId1 -> blob1))
//    val retrievedBlob = nodeStore.getNodeById(1).get.properties(propId1).asInstanceOf[BlobPointer].getBlobs(nodeId1, propId1)
//    Assert.assertEquals(blob1.length, retrievedBlob.next().length)
//
//    val propId2: Int = 101
//    val blob2 = Blob.fromFile(new File(s"${TestUtils.getModuleRootPath}/src/test/testInput/car2.jpg"))
//    nodeStore.nodeSetProperty(1L, propId2, blob2)
//    val retrievedBlob2 = nodeStore.getNodeById(1).get.properties(propId2).asInstanceOf[BlobPointer].getBlobs(nodeId1, propId2)
//    Assert.assertEquals(blob2.length, retrievedBlob2.next().length)
//
//    nodeStore.nodeRemoveProperty(1L, propId2)
//    Assert.assertEquals(1, nodeStore.getNodeById(1).get.properties.size)
//    nodeStore.deleteNode(1L)
//
//    val inputBlobArr = Array(blob1, blob2)
//    nodeStore.addNode(1L, Array(1), Map(propId1 -> inputBlobArr))
//    val blobs = nodeStore.getNodeById(1).get.properties(propId1).asInstanceOf[BlobPointer].getBlobs(1L, propId1)
//    Assert.assertEquals(inputBlobArr(0).length, blobs.next().length)
//    Assert.assertEquals(inputBlobArr(1).length, blobs.next().length)
//    nodeStore.deleteNode(1)
//
//    // relation addRelation relationSetProperty relationRemoveProperty deleteRelation
//    relationshipStore.addRelation(100, 111, 222, 1, Map(propId1 -> blob1))
//    val blob3 = relationshipStore.getRelationById(100).get.properties(propId1).asInstanceOf[BlobPointer].getBlobs(100, propId1)
//    Assert.assertEquals(blob1.length, blob3.next().length)
//
//    relationshipStore.relationSetProperty(100, propId2, blob2)
//    val blob4 = relationshipStore.getRelationById(100).get.properties(propId2).asInstanceOf[BlobPointer].getBlobs(100, propId2)
//    Assert.assertEquals(blob2.length, blob4.next().length)
//
//    relationshipStore.relationRemoveProperty(100, propId2)
//    Assert.assertEquals(1, relationshipStore.getRelationById(100).get.properties.size)
//    relationshipStore.deleteRelation(100)
//
//    relationshipStore.addRelation(100, 111, 222, 1, Map(propId1 -> inputBlobArr))
//    val blob5 = relationshipStore.getRelationById(100).get.properties(propId1).asInstanceOf[BlobPointer].getBlobs(100, propId1)
//    Assert.assertEquals(inputBlobArr(0).length, blob5.next().length)
//    Assert.assertEquals(inputBlobArr(1).length, blob5.next().length)
//    relationshipStore.deleteRelation(100)
  }

}
