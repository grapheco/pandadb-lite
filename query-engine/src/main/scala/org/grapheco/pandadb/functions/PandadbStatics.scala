package org.grapheco.pandadb.functions

import org.grapheco.lynx.func.LynxProcedure
import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.composite.{LynxList, LynxMap}
import org.grapheco.lynx.types.property.{LynxInteger, LynxString}
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.facade.{GraphFacade, SystemFacade}

class PandadbStatics {

  val embeddedDB = SystemFacade.getUserActiveDb("panda").asInstanceOf[GraphFacade]//todo use current user
  val staticsStore = embeddedDB.statisticsStoreAPI.newTransaction()

  @LynxProcedure(name = "db.index.schema.statics")
  def getSchemaStatics(): Map[String,Map[String,Long]] ={
    val nodeMap = staticsStore.getNodeLabelNameCountMap
    val relMap = staticsStore.getRelationTypeNameCountMap
      .filter(x=>x._2!=0L)
    val blobCount = staticsStore.blobCount
    Map("nodeMap"->nodeMap, "relMap"->relMap, "blobCount"->Map("blobCount"->blobCount))
  }

  @LynxProcedure(name = "db.schema.statics")
  def getBlobStatics(): LynxMap = {
    val nodeMap: Map[String, Long] = staticsStore.getNodeLabelNameCountMap.filter(x => x._2 != 0L)
    val relMap: Map[String, Long] = staticsStore.getRelationTypeNameCountMap.filter(x => x._2 != 0L)
    val nodeCount = staticsStore.nodeCount
    val relCount = staticsStore.relationCount
    val map = scala.collection.mutable.Map[String, LynxValue]()
    map.put("labels", LynxList(nodeMap.keys.toList.map(LynxString(_))))
    map.put("types", LynxList(relMap.keys.toList.map(LynxString(_))))
    map.put("nodeCount", LynxInteger(nodeCount))
    map.put("relCount", LynxInteger(relCount))
    LynxMap(map.toMap)
  }
}
