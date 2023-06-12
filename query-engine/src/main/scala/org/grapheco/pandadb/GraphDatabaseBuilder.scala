package org.grapheco.pandadb

import org.grapheco.pandadb.blob.{CoordinateBlobClient, MinioCoordinateBlobClient}
import org.grapheco.pandadb.facade.GraphFacade
import org.grapheco.pandadb.store.index.{ESClientAPI, IndexStore}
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

    val nodeMetaDB = RocksDBStorage.getDB(s"${dataPath}/${DBNameMap.nodeMetaDB}")
    val nodeStore = new NodeStoreAPI(s"${dataPath}/${DBNameMap.nodeDB}", "default",
      s"${dataPath}/${DBNameMap.nodeLabelDB}", "default", nodeMetaDB)
    val relationMetaDB = RocksDBStorage.getDB(s"${dataPath}/${DBNameMap.relationMetaDB}")
    val relationStore = new RelationshipStoreAPI(s"${dataPath}/${DBNameMap.relationDB}", "default",
      s"${dataPath}/${DBNameMap.inRelationDB}", "default", s"${dataPath}/${DBNameMap.outRelationDB}", "default",
      s"${dataPath}/${DBNameMap.relationLabelDB}", "default", relationMetaDB)

    val blobStore:CoordinateBlobClient = MinioCoordinateBlobClient

    val indexMetaDB = RocksDBStorage.getDB(s"${dataPath}/${DBNameMap.indexMetaDB}")
    val indexStore = new IndexStore(indexMetaDB)

    val statisticsDB = RocksDBStorage.getDB(s"${dataPath}/${DBNameMap.statisticsDB}")
    val statisticsStrore = new StatisticsStoreAPI(statisticsDB, nodeStore, relationStore)
    statisticsStrore.init()
    var graphFacade:GraphFacade = null
    if(PandaInstanceContext.keys.contains("esHostName")&&PandaInstanceContext.keys.contains("esPort")){
      graphFacade = new GraphFacade(
        nodeStore,
        relationStore,
        blobStore,
        indexStore,
        statisticsStrore,
        () => {},
//        Some(new ESClientAPI(PandaInstanceContext.getESHostName(),PandaInstanceContext.getESPort())) //TODO use abs index store api
      )
    }else{
      graphFacade = new GraphFacade(
        nodeStore,
        relationStore,
        blobStore,
        indexStore,
        statisticsStrore,
        () => {},
      )
    }
    graphFacade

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
