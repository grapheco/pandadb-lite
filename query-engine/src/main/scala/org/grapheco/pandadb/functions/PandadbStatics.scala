package org.grapheco.pandadb.functions

import org.grapheco.lynx.func.LynxProcedure
import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.composite.{LynxList, LynxMap}
import org.grapheco.lynx.types.property.{LynxInteger, LynxString}
import org.grapheco.pandadb.facade.PandaTransactionImpl

class PandadbStatics(pandaTransactionImpl: PandaTransactionImpl) {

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

    val statics = pandaTransactionImpl.schemaStatics()
    val nodeMap = statics.get("nodeMap").get.filter(x=>x._2!=0L)
    val relMap = statics.get("relMap").get
      .filter(x=>x._2!=0L)
    val blobCount = statics.get("blobCount").get.get("blobCount").get
    Map("nodeMap"->nodeMap, "relMap"->relMap, "blobCount"->Map("blobCount"->blobCount))
  }

  @LynxProcedure(name = "db.schema.statics")
  def getBlobStatics(): LynxMap = {
    val statics = pandaTransactionImpl.schemaStatics()
    val nodeMap = statics.get("nodeMap").get.filter(x=>x._2!=0L)
    val relMap = statics.get("relMap").get.filter(x=>x._2!=0L)
    val nodeCount = nodeMap.map(_._2).reduceOption(_ + _)
    val relCount = relMap.map(_._2).reduceOption(_ + _)
    val map = scala.collection.mutable.Map[String, LynxValue]()
    map.put("labels", LynxList(nodeMap.keys.toList.map(LynxString(_))))
    map.put("types", LynxList(relMap.keys.toList.map(LynxString(_))))
    map.put("nodeCount", LynxInteger(nodeCount.getOrElse(0L)))
    map.put("relCount", LynxInteger(relCount.getOrElse(0L)))
    LynxMap(map.toMap)
  }
}
