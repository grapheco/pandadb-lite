package org.grapheco.pandadb.functions

import org.grapheco.lynx.func.LynxProcedure
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.store.meta.StatisticsStoreAPI
import org.grapheco.pandadb.store.node.NodeStoreAPI
import org.grapheco.pandadb.store.relationship.RelationshipStoreAPI

class PandadbStatics {

  val nodeStore = PandaInstanceContext.getObject("nodeStore").asInstanceOf[NodeStoreAPI]
  val relationshipStore = PandaInstanceContext.getObject("relationStore").asInstanceOf[RelationshipStoreAPI]
  val staticsStore = PandaInstanceContext.getObject("statisticsStrore").asInstanceOf[StatisticsStoreAPI]

  @LynxProcedure(name = "db.index.schema.statics")
  def getSchemaStatics(): Map[String,Map[String,Long]] ={
    val nodeMap = staticsStore.getNodeLabelCountMap.map(x => (nodeStore.getLabelName(x._1).get, x._2)).filter(x=>x._2!=0L)
    val relMap = staticsStore.getRelationTypeCountMap.map(x => (relationshipStore.getRelationTypeName(x._1).get, x._2))
      .filter(x=>x._2!=0L)
    val blobCount = staticsStore.blobCount
    Map("nodeMap"->nodeMap, "relMap"->relMap, "blobCount"->Map("blobCount"->blobCount))
  }

  @LynxProcedure(name = "db.blob.schema.statics")
  def getBlobStatics(): Map[String, Map[String, Long]] = {
    val nodeMap = staticsStore.getNodeLabelCountMap.map(x => (nodeStore.getLabelName(x._1).get, x._2))
    val relMap = staticsStore.getRelationTypeCountMap.map(x => (relationshipStore.getRelationTypeName(x._1).get, x._2))
    Map("nodeMap" -> nodeMap, "relMap" -> relMap)
  }
}
