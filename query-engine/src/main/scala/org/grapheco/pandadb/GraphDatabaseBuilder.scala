package org.grapheco.pandadb

import org.grapheco.pandadb.facade.GraphFacade
import org.grapheco.pandadb.store.blob.BlobStoreAPI
import org.grapheco.pandadb.store.index.{IndexMetaStore, IndexStoreAPI, PandaDBIndexManager}
import org.grapheco.pandadb.store.meta.{DBNameMap, StatisticsStoreAPI}
import org.grapheco.pandadb.store.node.NodeStoreAPI
import org.grapheco.pandadb.store.relationship.RelationshipStoreAPI
import org.grapheco.pandadb.store.storage.RocksDBStorage
import org.grapheco.pandadb.util.Logging

import java.io.File

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 16:31 2022/3/31
 * @Modified By:
 */
object GraphDatabaseBuilder extends Logging {

  def newEmbeddedDatabase(dataPath: String, rocksdbConfPath: String = "default"): GraphFacade = {
    val file = new File(dataPath)
    if (!file.exists()) {
      file.mkdirs()
      logger.info(s"New created data path (${dataPath})")
    }
    else {
      if (file.isFile) {
        throw new Exception(s"The data path (${dataPath}) is invalid: not directory")
      }
    }

    val blobStoreDB = RocksDBStorage.getDB(s"${dataPath}/${DBNameMap.unstructuredDB}")
    val blobStore = new BlobStoreAPI(blobStoreDB)

    val nodeMetaDB = RocksDBStorage.getDB(s"${dataPath}/${DBNameMap.nodeMetaDB}")
    val nodeStore = new NodeStoreAPI(s"${dataPath}/${DBNameMap.nodeDB}", "default",
      s"${dataPath}/${DBNameMap.nodeLabelDB}", "default", nodeMetaDB, blobStore)
    val relationMetaDB = RocksDBStorage.getDB(s"${dataPath}/${DBNameMap.relationMetaDB}")
    val relationStore = new RelationshipStoreAPI(s"${dataPath}/${DBNameMap.relationDB}", "default",
      s"${dataPath}/${DBNameMap.inRelationDB}", "default", s"${dataPath}/${DBNameMap.outRelationDB}", "default",
      s"${dataPath}/${DBNameMap.relationLabelDB}", "default", relationMetaDB)

    val indexStoreAPI = new IndexStoreAPI(dataPath)
    val indexManager: PandaDBIndexManager = new PandaDBIndexManager(indexStoreAPI, nodeStore)
    PandaInstanceContext.setObject("PandaDBIndexManager", indexManager)
    PandaInstanceContext.setObject("nodeStore", nodeStore)
    PandaInstanceContext.setObject("relationStore", relationStore)

    val statisticsDB = RocksDBStorage.getDB(s"${dataPath}/${DBNameMap.statisticsDB}")
    val statisticsStrore = new StatisticsStoreAPI(statisticsDB, nodeStore, relationStore)
    statisticsStrore.init()
    PandaInstanceContext.setObject("statisticsStrore", statisticsStrore)

    new GraphFacade(
      nodeStore,
      relationStore,
      blobStore,
      indexManager,
      statisticsStrore,
      () => {},
    )
  }

  private def checkDir(dir: String): Unit = {
    val file = new File(dir)
    if (!file.exists()) {
      file.mkdirs()
      logger.info(s"New created data path (${dir})")
    }
    else {
      if (!file.isDirectory) {
        throw new Exception(s"The data path (${dir}) is invalid: not directory")
      }
    }
  }

  private def assureFileExist(path: String): Unit = {
    val file = new File(path)
    if (!file.exists()) {
      throw new Exception(s"Can not find file (${path}) !")
    }
    else if (!file.isFile) {
      throw new Exception(s"The file (${path}) is invalid: not file")
    }
  }
}
