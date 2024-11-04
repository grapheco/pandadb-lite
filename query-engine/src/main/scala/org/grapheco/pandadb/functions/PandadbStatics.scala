package org.grapheco.pandadb.functions

import org.grapheco.lynx.func.LynxProcedure
import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.composite.{LynxList, LynxMap}
import org.grapheco.lynx.types.property.{LynxInteger, LynxString}
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.facade.{GraphDatabaseService, GraphFacade, SystemFacade}

class PandadbStatics {

  private def mergeMap(iterable: Iterable[Map[String, Long]]): Map[String, Long] = {
    iterable
      .reduce((map1, map2) => {
        map1 ++ map2.map { case (k, v) =>
          k -> (v + map1.getOrElse(k, 0L))
        }
      })
  }

  @LynxProcedure(name = "db.index.schema.statics")
  def getSchemaStatics(): Map[String,Map[String,Long]] ={
    val statics = SystemFacade.initStatistic()
    val nodeMap = mergeMap(statics.map(_._4)).filter(x=>x._2!=0L)
    val relMap = mergeMap(statics.map(_._5))
      .filter(x=>x._2!=0L)
    val blobCount = statics.map(_._3).reduce(_ + _)
    Map("nodeMap"->nodeMap, "relMap"->relMap, "blobCount"->Map("blobCount"->blobCount))
  }

  @LynxProcedure(name = "db.schema.statics")
  def getBlobStatics(): LynxMap = {
    val statics = SystemFacade.initStatistic()
    val nodeMap: Map[String, Long] = mergeMap(statics.map(_._4)).filter(x=>x._2!=0L)
    val relMap: Map[String, Long] =  mergeMap(statics.map(_._5)).filter(x => x._2 != 0L)
    val nodeCount = statics.map(_._1).reduce(_ + _)
    val relCount = statics.map(_._2).reduce(_ + _)
    val map = scala.collection.mutable.Map[String, LynxValue]()
    map.put("labels", LynxList(nodeMap.keys.toList.map(LynxString(_))))
    map.put("types", LynxList(relMap.keys.toList.map(LynxString(_))))
    map.put("nodeCount", LynxInteger(nodeCount))
    map.put("relCount", LynxInteger(relCount))
    LynxMap(map.toMap)
  }
}
