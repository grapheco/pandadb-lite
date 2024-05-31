package org.grapheco.pandadb.ldbc.performance

import org.grapheco.pandadb.store.blob.BlobStoreAPI
import org.grapheco.pandadb.store.meta.DBNameMap
import org.grapheco.pandadb.store.node.NodeStoreAPI
import org.grapheco.pandadb.store.relationship.RelationshipStoreAPI
import org.grapheco.pandadb.store.storage.{KeyValueDB, RocksDBStorage, RocksDBStorageTX}
import org.grapheco.pandadb.util.Logging

/**
 * @program: PandaDB-Embedded
 * @description:
 * @author: LiamGao
 * @create: 2022-03-24 16:53
 */
class PerformanceRunner(dbPath: String, testScanAllNodeData: Boolean) extends Logging{
  private var nodeMetaDB: KeyValueDB = _
  private var relationMetaDB: KeyValueDB = _
  private var unstructuredDB: RocksDBStorageTX = _

  private var nodeStore: NodeStoreAPI = _
  private var relationshipStore: RelationshipStoreAPI = _
  private var blobStore: BlobStoreAPI = _

  private def initDB(): Unit = {
    nodeMetaDB = RocksDBStorage.getDB(s"${dbPath}/${DBNameMap.nodeMetaDB}")
    relationMetaDB = RocksDBStorage.getDB(s"${dbPath}/${DBNameMap.relationMetaDB}")
    unstructuredDB = RocksDBStorage.getTXDB(s"${dbPath}/${DBNameMap.unstructuredDB}")

    blobStore = new BlobStoreAPI(unstructuredDB)
    nodeStore = new NodeStoreAPI(s"${dbPath}/${DBNameMap.nodeDB}", "default",
      s"${dbPath}/${DBNameMap.nodeLabelDB}", "default", nodeMetaDB)
    relationshipStore = new RelationshipStoreAPI(s"${dbPath}/${DBNameMap.relationDB}", "default",
      s"${dbPath}/${DBNameMap.inRelationDB}", "default", s"${dbPath}/${DBNameMap.outRelationDB}", "default",
      s"${dbPath}/${DBNameMap.relationLabelDB}", "default", relationMetaDB)
  }

  def run(): Unit ={
    logger.info("============================= START PERFORMANCE TEST =============================")
    println()
    initDB()
    val nodePerformance = new NodePerformance(nodeStore, testScanAllNodeData)
    val relationPerformance = new RelationPerformance(relationshipStore)

    logger.info("============================= Start [NodeStoreAPI] Test =============================")
    nodePerformance.run()

    logger.info("============================= Start [RelationStoreAPI] Test =============================")
    relationPerformance.run()

    closeDB()
    logger.info("============================= FINISH PERFORMANCE TEST =============================")
  }

  private def closeDB(): Unit = {
    nodeStore.close()
    relationshipStore.close()
    blobStore.close()
  }
}
