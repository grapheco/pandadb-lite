package org.grapheco.pandadb.functions

import org.grapheco.lynx.func.LynxProcedure
import org.grapheco.lynx.types.composite.LynxList
import org.grapheco.lynx.types.property.{LynxInteger, LynxString}
import org.grapheco.pandadb.store.index.PandaDBIndexManager
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.facade.{GraphFacade, SystemFacade}

import scala.collection.mutable.ArrayBuffer

/**
 * @Author: RenHao
 * @Description:
 * @Date: Created at 1/24/24 2:08 PM
 * @Modified By:
 */
class FullTextIndexFunctions {


  @LynxProcedure(name = "db.index.fulltext.queryNodes")
  def queryNodes(labelName: LynxString, propKey: LynxString, propValue: LynxString, limit: LynxInteger=LynxInteger(10)): LynxList = {
    val embeddedDB = SystemFacade.getUserActiveDb("panda").asInstanceOf[GraphFacade]//todo use current user

    val indexAPI = embeddedDB.indexAPI
    val nodeStore = embeddedDB.nodeStoreAPI

    val indexAPITX = indexAPI.beginTransaction()
    val nodeStoreAPITX = nodeStore.beginTransaction()
    val indexManager = new PandaDBIndexManager(indexAPITX, nodeStoreAPITX)
    try {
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
    }catch {
      case e:Exception => {
        indexAPITX.rollback()
        nodeStoreAPITX.rollback()
        throw e
      }
    }finally {
      indexAPITX.commit()
      nodeStoreAPITX.commit()
      indexAPITX.close()
      nodeStoreAPITX.close()
    }

  }

  @LynxProcedure(name = "db.index.fulltext.createNodeIndex")
  def createFullTextIndex(labelName: LynxString, properties: LynxString): Unit = {
    val embeddedDB = SystemFacade.getUserActiveDb("panda").asInstanceOf[GraphFacade]//todo use current user

    val indexAPI = embeddedDB.indexAPI
    val nodeStore = embeddedDB.nodeStoreAPI

    val indexAPITX = indexAPI.beginTransaction()
    val nodeStoreAPITX = nodeStore.beginTransaction()
    val indexManager = new PandaDBIndexManager(indexAPITX, nodeStoreAPITX)
    try {
      indexManager.createFullTextIndex(labelName, properties)
    }catch {
      case e:Exception => {
        indexAPITX.rollback()
        nodeStoreAPITX.rollback()
        throw e
      }
    }finally {
      indexAPITX.commit()
      nodeStoreAPITX.commit()
      indexAPITX.close()
      nodeStoreAPITX.close()
    }

  }

  @LynxProcedure(name = "db.index.fulltext.dropNodeIndex")
  def dropFullTextIndex(labelName: LynxString, properties: LynxString): Unit = {
    val embeddedDB = SystemFacade.getUserActiveDb("panda").asInstanceOf[GraphFacade]//todo use current user

    val indexAPI = embeddedDB.indexAPI
    val nodeStore = embeddedDB.nodeStoreAPI

    val indexAPITX = indexAPI.beginTransaction()
    val nodeStoreAPITX = nodeStore.beginTransaction()
    val indexManager = new PandaDBIndexManager(indexAPITX, nodeStoreAPITX)
    try {
      indexManager.dropFullTextIndex(labelName, properties)
    }catch {
      case e:Exception => {
        indexAPITX.rollback()
        nodeStoreAPITX.rollback()
        throw e
      }
    }finally {
      indexAPITX.commit()
      nodeStoreAPITX.commit()
      indexAPITX.close()
      nodeStoreAPITX.close()
    }


  }
}
