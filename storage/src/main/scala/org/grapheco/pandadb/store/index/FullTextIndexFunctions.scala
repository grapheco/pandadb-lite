package org.grapheco.pandadb.store.index

import org.grapheco.lynx.func.LynxProcedure
import org.grapheco.lynx.types.composite.LynxList
import org.grapheco.lynx.types.property.{LynxInteger, LynxString}
import org.grapheco.pandadb.PandaInstanceContext

class FullTextIndexFunctions{

    val indexManager = PandaInstanceContext.getObject("PandaDBIndexManager").asInstanceOf[PandaDBIndexManager]

    @LynxProcedure(name = "db.index.fulltext.queryNodes")
    def queryNodes(labelName: LynxString, propKey: LynxString, propValue: LynxString): LynxList = {
      val iter = indexManager.queryNodes(labelName, propKey, propValue)
      LynxList(iter.map(LynxInteger(_)).toList)
    }

  @LynxProcedure(name = "db.index.fulltext.createNodeIndex")
  def createFullTextIndex(labelName: LynxString, properties: LynxString): Unit = {
    indexManager.createFullTextIndex(labelName, properties)
  }

  @LynxProcedure(name = "db.index.fulltext.dropNodeIndex")
  def dropFullTextIndex(labelName: LynxString, properties: LynxString): Unit ={
    indexManager.dropFullTextIndex(labelName, properties)
  }


}
