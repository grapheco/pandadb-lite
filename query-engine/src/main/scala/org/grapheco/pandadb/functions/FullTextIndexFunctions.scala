package org.grapheco.pandadb.functions

import org.grapheco.lynx.func.LynxProcedure
import org.grapheco.lynx.types.composite.{LynxList, LynxMap}
import org.grapheco.lynx.types.property.{LynxInteger, LynxString}
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.store.index.PandaDBIndexManager
import org.grapheco.pandadb.store.node.{NodeStoreAPI, StoredNode, StoredNodeWithProperty}
import org.grapheco.pandadb.graph.{LynxNodeId, LynxRelationshipId, PandaNode, PandaRelationship}

import scala.collection.mutable.ArrayBuffer

/**
 * @Author: RenHao
 * @Description:
 * @Date: Created at 1/24/24 2:08 PM
 * @Modified By:
 */
class FullTextIndexFunctions {
  val indexManager = PandaInstanceContext.getObject("PandaDBIndexManager").asInstanceOf[PandaDBIndexManager]
  val nodeStore = PandaInstanceContext.getObject("nodeStore").asInstanceOf[NodeStoreAPI]


  @LynxProcedure(name = "db.index.fulltext.queryNodes")
  def queryNodes(labelName: LynxString, propKey: LynxString, propValue: LynxString, limit: LynxInteger=LynxInteger(10)): LynxList = {
    val iter = indexManager.queryNodes(labelName, propKey, propValue)
    var num = 0
    val arr = new ArrayBuffer[Long]()
    while (iter.hasNext){
      arr.append(iter.next())
      num+=1
      if(num==limit.value){
        return LynxList(arr.toList.map(LynxInteger(_)))
      }
    }
    LynxList(arr.toList.map(LynxInteger(_)))
  }

  @LynxProcedure(name = "db.index.fulltext.createNodeIndex")
  def createFullTextIndex(labelName: LynxString, properties: LynxString): Unit = {
    indexManager.createFullTextIndex(labelName, properties)
  }

  @LynxProcedure(name = "db.index.fulltext.dropNodeIndex")
  def dropFullTextIndex(labelName: LynxString, properties: LynxString): Unit = {
    indexManager.dropFullTextIndex(labelName, properties)
  }
}
