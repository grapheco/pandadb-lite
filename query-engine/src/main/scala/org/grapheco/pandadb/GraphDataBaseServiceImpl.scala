package org.grapheco.pandadb

import org.grapheco.lynx.{LynxRecord, LynxResult}
import org.grapheco.pandadb.facade.{GraphFacade, PandaTransaction}
import org.grapheco.pandadb.store.blob.{BlobStoreAPI, BlobStoreTransactionAPI}
import org.grapheco.pandadb.store.index.{IndexAPI, IndexTransaction}
import org.grapheco.pandadb.store.meta.StatisticsStoreAPI
import org.grapheco.pandadb.store.node.{NodeStoreAPI, NodeStoreTransactionAPI}
import org.grapheco.pandadb.store.relationship.{RelationshipStoreAPI, RelationshipStoreTX}

/**
 * @Author renhao
 * @Description:
 * @Data 2024/5/30 16:02
 * @Modified By:
 */
class GraphDataBaseServiceImpl(val nodeStoreAPI: NodeStoreAPI, val relationshipStoreAPI: RelationshipStoreAPI
                               ,val blobStoreAPI: BlobStoreAPI, val indexAPI: IndexAPI
                               , val statisticsStoreAPI: StatisticsStoreAPI) extends GraphDataBaseService {

  override def cypherTransactionally(cypher: String, params: Map[String, Any]): LynxResult = {
    val graphFacade: PandaTransaction = beginTransaction()
    try {
      graphFacade.cypher(cypher, params)
    }catch {
      case e: Exception => {
        graphFacade.rollback()
        throw e
      }
    }finally {
      graphFacade.commit()
      graphFacade.close()
    }
  }

  override def beginTransaction(): GraphFacade = {
    val nodeStoreTX: NodeStoreTransactionAPI = nodeStoreAPI.beginTransaction()
    val relationStoreTX: RelationshipStoreTX = relationshipStoreAPI.beginTransaction()
    val indexTX: IndexTransaction = indexAPI.beginTransaction()
    val blobStore: BlobStoreTransactionAPI = blobStoreAPI.beginTransaction()
    val staticsStore: StatisticsStoreAPI = statisticsStoreAPI
    new GraphFacade(nodeStoreTX, relationStoreTX, blobStore, indexTX, staticsStore)
  }

  override def close(): Unit = {
    nodeStoreAPI.close()
    relationshipStoreAPI.close()
    blobStoreAPI.close()
    indexAPI.close()
    statisticsStoreAPI.flush()
    statisticsStoreAPI.close()
  }
}
