package org.grapheco.pandadb

import org.grapheco.pandadb.graph.GraphModel
import org.grapheco.pandadb.store.node.NodeStoreAPI
import org.grapheco.pandadb.store.relationship.RelationshipStoreAPI
import org.grapheco.pandadb.store.storage.{KeyValueDB, RocksDBStorage}

import java.io.File

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 8:24 下午 2022/2/6
 * @Modified By:
 */
object PandaDBInstance {
//  val confMap: Map[]
  def main(args: Array[String]): Unit = {

  }
}

class PandaDBInstance(dbPath: String, configPath: String) {
  val metaDB: KeyValueDB = RocksDBStorage.getDB(s"${dbPath}/metaDB")
  val nodeStore: NodeStoreAPI = new NodeStoreAPI(dbPath, rocksdbCfgPath =  configPath, metaDB)
  val relationshipStore: RelationshipStoreAPI =new RelationshipStoreAPI(dbPath, rocksdbCfgPath = configPath, metaDB)

  val graphModel: GraphModel = new GraphModel(nodeStore, relationshipStore, metaDB)

  val aiConfFile: File = new File("")

}
