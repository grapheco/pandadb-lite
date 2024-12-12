package org.grapheco.pandadb.store.index

import org.grapheco.lynx
import org.grapheco.lynx.runner.{Index, IndexManager}
import org.grapheco.pandadb.store.node.NodeStoreSPI
import org.grapheco.lynx.types.property.LynxString
import org.grapheco.lynx.types.structural.{LynxNodeLabel, LynxPropertyKey}
import org.grapheco.pandadb.store.transaction.TransactionState

import scala.util.{Failure, Success}

class PandaDBIndexManager(indexStoreAPI: IndexTransaction, _nodeStore: NodeStoreSPI) extends IndexManager with IndexHandlerCache{

  nodeStore = _nodeStore

  val indexMetaStore = indexStoreAPI.getIndexMetaStore()

  initCache(indexStoreAPI)

  import scala.concurrent.ExecutionContext.Implicits.global

  private def initPandaIndex(index: lynx.runner.Index, status: Int, driver: String) = {
    val labelId: Int = nodeStore.getLabelId(index.labelName.value).getOrElse(throw new Exception(s"lynxIndex2Index: no labelName ${index.labelName}"))
    val propids = index.properties.map(propertyKey => nodeStore.getPropertyKeyId(propertyKey.value).getOrElse(throw new Exception(s"lynxIndex2Index: propertyName $propertyKey missing")))
    PandadbIndex(indexStoreAPI.getPandaDBIndexId(), labelId, propids, status, driver)
  }


  def createIndex(pandaIndex: PandadbIndex, indexName:String, handler: IndexHandler): Unit = this.synchronized {

    indexMetaStore.add(pandaIndex)
    indexStoreAPI.setState(TransactionState.AWAITING_PREPARE)
    indexingQueue = indexingQueue andThen {
      case _ => try {
        handler.indexBatch(nodeStore.getPropsByLabel(pandaIndex.labelId, pandaIndex.propertyIds.head))
        putCache(handler, indexMetaStore.changeStatus(pandaIndex, IndexStatus.ready.id))
        logger.info(s"Index $indexName building finished")
      } catch {
        case e: Exception => {
          val err = s"Index $indexName building failed: $e"
          logger.error(err)
          removeCache(handler)
          handler.destroy()
          logger.info(s"Index $indexName building reverted")
          indexMetaStore.delete(pandaIndex)
          throw IndexFailedException(e.getMessage)
        }
      }
    }
    indexingQueue.onComplete{
      case Success(_) => indexStoreAPI.setState(TransactionState.PREPARED)
        indexStoreAPI.commit()
        indexStoreAPI.close()
      case Failure(e) => logger.info(s"Indexing failed with exception: $e")
    }
  }

  def createIndexN(index: Index): Unit = {
    val handlerP = getIndexHandlersAgainstLynxIndex(index)
    val pandaIndexP = getPandaIndexAgainstLynxIndex(index)
    if(handlerP.nonEmpty || pandaIndexP.nonEmpty){
      removeCache(handlerP.get)
      indexMetaStore.changeStatus(pandaIndexP.get, IndexStatus.deleting.id)
      handlerP.get.destroy()
      indexMetaStore.delete(pandaIndexP.get)
      logger.info(s"Index $index has been dropped")
    }

    val pandaIndex = initPandaIndex(index, IndexStatus.indexing.id, "NativePandaDBIndexHandler")
    indexMetaStore.add(pandaIndex)
    indexStoreAPI.setState(TransactionState.AWAITING_PREPARE)
    val handler = initPandaDBIndexHandler(pandaIndex, indexStoreAPI)
    val indexName = getLynxIndexName(index)

    try {
      handler.indexBatch(nodeStore.getPropsByLabel(pandaIndex.labelId, pandaIndex.propertyIds.head))
      putCache(handler, indexMetaStore.changeStatus(pandaIndex, IndexStatus.ready.id))
      logger.info(s"Index $indexName building finished")
    } catch {
      case e: Exception => {
        val err = s"Index $indexName building failed: $e"
        logger.error(err)
        removeCache(handler)
        handler.destroy()
        logger.info(s"Index $indexName building reverted")
        indexMetaStore.delete(pandaIndex)
        throw IndexFailedException(e.getMessage)
      }
    }
    indexStoreAPI.setState(TransactionState.PREPARED)
  }

  override def createIndex(index: Index): Unit = {
    if (getPandaIndexAgainstLynxIndex(index).nonEmpty) {
      throw IndexDuplicatedException(index.toString)
    }
    val pandaIndex = initPandaIndex(index, IndexStatus.indexing.id, "NativePandaDBIndexHandler")
    createIndex(pandaIndex, getLynxIndexName(index), initPandaDBIndexHandler(pandaIndex, indexStoreAPI))
  }
  override def dropIndex(index: Index): Unit = {
    val handler = getIndexHandlersAgainstLynxIndex(index).getOrElse {
      throw IndexNotFoundException(index.toString)
    }
    val pandaIndex = getPandaIndexAgainstLynxIndex(index).getOrElse {
      throw IndexNotFoundException(index.toString)
    }
    if (pandaIndex.status != IndexStatus.ready.id) throw IndexUnReadyException()
    removeCache(handler)
    indexMetaStore.changeStatus(pandaIndex, IndexStatus.deleting.id)
    handler.destroy()
    indexMetaStore.delete(pandaIndex)
    logger.info(s"Index $index has been dropped")
  }

  override def indexes: Array[Index] = ???

  def queryNodes(labelName: LynxString, proKey: LynxString, proValue: LynxString): Iterator[Long] = {
    val index = Index(LynxNodeLabel(labelName.value), Set(LynxPropertyKey(proKey.value)))
    val handler = getIndexHandlersAgainstLynxIndex(index).getOrElse {
      throw IndexNotFoundException(index.toString)
    }
    val pandaIndex = getPandaIndexAgainstLynxIndex(index).getOrElse {
      throw IndexNotFoundException(index.toString)
    }
    val propertyKeyId = nodeStore.getPropertyKeyId(proKey.value).getOrElse(throw new Exception(s"lynxIndex2Index: propertyName ${proKey.value} missing")).toString
    handler.search(Map(propertyKeyId->proValue.value))
  }

  def createFullTextIndex(labelName: LynxString, properties: LynxString): Unit = {
    val index = Index(LynxNodeLabel(labelName.value),Set(LynxPropertyKey(properties.value)))
    if (getPandaIndexAgainstLynxIndex(index).nonEmpty) {
      throw IndexDuplicatedException(index.toString)
    }
    val pandaIndex = initPandaIndex(index, IndexStatus.indexing.id,"NativeFulltextIndexHandler")
    val handler = initIndexHandler(pandaIndex, nodeStore.getDBPath())
    createIndex(pandaIndex, getLynxIndexName(pandaIndex), handler)
  }

  def dropFullTextIndex(labelName: LynxString, properties: LynxString): Unit = {
    val index = Index(LynxNodeLabel(labelName.value),Set(LynxPropertyKey(properties.value)))
    val handler = getIndexHandlersAgainstLynxIndex(index).getOrElse {
      throw IndexNotFoundException(index.toString)
    }
    val pandaIndex = getPandaIndexAgainstLynxIndex(index).getOrElse {
      throw IndexNotFoundException(index.toString)
    }
    if (pandaIndex.status != IndexStatus.ready.id) throw IndexUnReadyException()
    removeCache(handler)
    indexMetaStore.changeStatus(pandaIndex, IndexStatus.deleting.id)
    handler.destroy()
    indexMetaStore.delete(pandaIndex)
    logger.info(s"Index $index has been dropped")
  }

}

case class IndexDuplicatedException(message: String) extends  Exception (message)
case class IndexNotFoundException(message: String="") extends  Exception (message)
case class IndexFailedException(message: String) extends  Exception (message)
case class IndexUnReadyException(message: String="") extends  Exception (message)
