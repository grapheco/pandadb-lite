package org.grapheco.pandadb.functions

import org.grapheco.lynx.func.LynxProcedure
import org.grapheco.pandadb.{GraphDataBaseServiceImpl, PandaInstanceContext}
import org.grapheco.pandadb.store.meta.StatisticsStoreAPI

class PandadbStatics {

  val embeddedDB = PandaInstanceContext.getObject("embeddedDB").asInstanceOf[GraphDataBaseServiceImpl]
  val staticsStore = embeddedDB.statisticsStoreAPI

  @LynxProcedure(name = "db.index.schema.statics")
  def getSchemaStatics(): Map[String,Map[String,Long]] ={
    val nodeMap = staticsStore.getNodeLabelNameCountMap
    val relMap = staticsStore.getRelationTypeNameCountMap
      .filter(x=>x._2!=0L)
    val blobCount = staticsStore.blobCount
    Map("nodeMap"->nodeMap, "relMap"->relMap, "blobCount"->Map("blobCount"->blobCount))
  }

  @LynxProcedure(name = "db.blob.schema.statics")
  def getBlobStatics(): Map[String, Map[String, Long]] = {
    val nodeMap = staticsStore.getNodeLabelNameCountMap
    val relMap = staticsStore.getRelationTypeNameCountMap
    Map("nodeMap" -> nodeMap, "relMap" -> relMap)
  }
}
