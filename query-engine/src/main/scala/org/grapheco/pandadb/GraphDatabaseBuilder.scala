package org.grapheco.pandadb

import com.typesafe.scalalogging.StrictLogging
import org.grapheco.pandadb.facade.GraphFacade
import org.grapheco.pandadb.store.index.ESClientAPI
import org.grapheco.pandadb.store.meta.Statistics
import org.grapheco.pandadb.store.node.NodeStoreAPI
import org.grapheco.pandadb.store.relationship.RelationshipStoreAPI
import org.grapheco.pandadb.store.storage.RocksDBStorage

import java.io.File

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 16:31 2022/3/31
 * @Modified By:
 */
object GraphDatabaseBuilder extends StrictLogging {

  val subDirs = Set("auth", "index", "indexId", "indexMeta", "nodeLabel", "nodeMeta", "nodes",
    "inEdge", "outEdge", "relationMeta", "relLabelIndex", "rels", "statistics", "metadata")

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

    val metaDB = RocksDBStorage.getDB(s"${dataPath}/metaDB")
    val nodeStore = new NodeStoreAPI(s"${dataPath}/nodeDB", "default",
      s"${dataPath}/nodeLabelDB", "default", metaDB)

    val relationStore = new RelationshipStoreAPI(
      s"${dataPath}/relationshipDB", "default",
      s"${dataPath}/inRelDB", "default", s"${dataPath}/outRelDB", "default",
      s"${dataPath}/relLabelDB", "default", metaDB)

    val statistics = new Statistics(dataPath, rocksdbConfPath)
    new GraphFacade(
      nodeStore,
      relationStore,
      statistics,
      () => {},
      new ESClientAPI("",123)
    )
  }

  //todo: add a main function for this obj, to enable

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
