package org.grapheco.pandadb.BlobTest

import org.apache.commons.io.FileUtils
import org.grapheco.lynx.cypherplus.blob.BlobId
import org.grapheco.lynx.cypherplus.{Blob, BlobWithId}
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.blob.{BlobPointer, MinioBlobValueManager, MinioClientFactory}
import org.grapheco.pandadb.store.meta.DBNameMap
import org.grapheco.pandadb.store.node.NodeStoreAPI
import org.grapheco.pandadb.store.relationship.RelationshipStoreAPI
import org.grapheco.pandadb.store.storage.{KeyValueDB, RocksDBStorage}
import org.grapheco.pandadb.test.TestUtils
import org.junit.{AfterClass, Assert, BeforeClass, Test}

import java.io.File
import scala.collection.mutable.ArrayBuffer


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
    PandaInstanceContext.setMinioEndPoint("http://49.232.48.155:9000")
    PandaInstanceContext.setMinioAccessKey("admin")
    PandaInstanceContext.setMinioSecretKey("admin123456")
    PandaInstanceContext.setMinioBucketName("test-bucket")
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
  val blobStore: Option[MinioBlobValueManager] = MinioClientFactory.getMinioBlobValueManager()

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
    val blobWithId1: BlobWithId = Blob.setId(
      Blob.fromFile(new File(s"${TestUtils.getModuleRootPath}/src/test/testInput/car1.jpg")),
      BlobId.fromPlainId(PandaInstanceContext.blobIdGenerator.nextId))
    nodeStore.addNode(1L, Array(1), Map(propId1 -> blobWithId1))
    val retrievedBlob = nodeStore.getNodeById(1).get.properties(propId1).asInstanceOf[BlobPointer].getBlob(blobStore.get)
    Assert.assertEquals(blobWithId1.length, retrievedBlob.length)

    val propId2: Int = 101
    val blobWithId2: BlobWithId = Blob.setId(
      Blob.fromFile(new File(s"${TestUtils.getModuleRootPath}/src/test/testInput/car2.jpg")),
      BlobId.fromPlainId(PandaInstanceContext.blobIdGenerator.nextId)
    )
    nodeStore.nodeSetProperty(1L, propId2, blobWithId2)
    val blob2 = nodeStore.getNodeById(1).get.properties(propId2).asInstanceOf[BlobPointer].getBlob(blobStore.get)
    Assert.assertEquals(blobWithId2.length, blob2.length)

    nodeStore.nodeRemoveProperty(1L, propId2)
    Assert.assertEquals(1, nodeStore.getNodeById(1).get.properties.size)
    nodeStore.deleteNode(1L)

    val inputBlobArr = Array(blobWithId1, blobWithId2)
    nodeStore.addNode(1L, Array(1), Map(propId1 -> inputBlobArr))
    val outputBlobArr: ArrayBuffer[Blob] = ArrayBuffer[Blob]()
    nodeStore.getNodeById(1).get.properties(propId1).asInstanceOf[Array[BlobPointer]].map {
      pointer =>
        outputBlobArr += pointer.getBlob(blobStore.get)
    }
    Assert.assertEquals(inputBlobArr(0).length, outputBlobArr(0).length)
    Assert.assertEquals(inputBlobArr(1).length, outputBlobArr(1).length)
    nodeStore.deleteNode(1)

    // relation addRelation relationSetProperty relationRemoveProperty deleteRelation
    relationshipStore.addRelation(100, 111, 222, 1, Map(propId1 -> blobWithId1))
    val blob3: Blob = relationshipStore.getRelationById(100).get.properties(propId1).asInstanceOf[BlobPointer].getBlob(blobStore.get)
    Assert.assertEquals(blobWithId1.length, blob3.length)

    relationshipStore.relationSetProperty(100, propId2, blobWithId2)
    val blob4 = relationshipStore.getRelationById(100).get.properties(propId2).asInstanceOf[BlobPointer].getBlob(blobStore.get)
    Assert.assertEquals(blobWithId2.length, blob4.length)

    relationshipStore.relationRemoveProperty(100, propId2)
    Assert.assertEquals(1, relationshipStore.getRelationById(100).get.properties.size)
    relationshipStore.deleteRelation(100)

    relationshipStore.addRelation(100, 111, 222, 1, Map(propId1 -> inputBlobArr))
    val outputBlobArr2: ArrayBuffer[Blob] = ArrayBuffer[Blob]()
    relationshipStore.getRelationById(100).get.properties(propId1).asInstanceOf[Array[BlobPointer]].map {
      pointer =>
        outputBlobArr2 += pointer.getBlob(blobStore.get)
    }
    Assert.assertEquals(inputBlobArr(0).length, outputBlobArr2(0).length)
    Assert.assertEquals(inputBlobArr(1).length, outputBlobArr2(1).length)
    relationshipStore.deleteRelation(100)
  }

}
