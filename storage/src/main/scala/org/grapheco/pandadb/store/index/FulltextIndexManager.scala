package org.grapheco.pandadb.store.index
import org.grapheco.lynx
import org.grapheco.pandadb.store.node.NodeStoreSPI

class FulltextIndexManager(indexStore: IndexStore, _nodeStore: NodeStoreSPI) extends lynx.runner.IndexManager with IndexHandlerCache {

  nodeStore = _nodeStore

  initCache(indexStore)

  import scala.concurrent.ExecutionContext.Implicits.global

  private def lynxIndex2PandaIndex(index: lynx.runner.Index, status: Int) = {
    val labelId: Int = nodeStore.getLabelId(index.labelName.value).getOrElse(throw new Exception(s"lynxIndex2Index: no labelName ${index.labelName}"))
    val ids = index.properties.map(propertyKey => nodeStore.getPropertyKeyId(propertyKey.value).getOrElse(throw new Exception(s"lynxIndex2Index: propertyName $propertyKey missing")))
    Index(getLynxIndexName(index), labelId, ids, status, getLynxIndexDriverName(index))
  }

  override def createIndex(index: lynx.runner.Index): Unit = this.synchronized {
    if (getPandaIndexAgainstLynxIndex(index).nonEmpty) {
      throw IndexDuplicatedException(index.toString)
    }
    val pandaIndex = lynxIndex2PandaIndex(index, IndexStatus.indexing.id)
    indexStore.add(pandaIndex)
    val handler = initIndexHandler(pandaIndex, nodeStore.getDBPath())
    indexingQueue = indexingQueue andThen {
      case _ => try {
        handler.indexBatch(nodeStore.getNodesByLabel(pandaIndex.labelId), true)
        putCache(handler, indexStore.changeStatus(pandaIndex, IndexStatus.ready.id))
        logger.info(s"Index $index building finished")
      } catch {
        case e: Exception => {
          val err = s"Index $index building failed: $e"
          logger.error(err)
          removeCache(handler)
          handler.destroy()
          logger.info(s"Index $index building reverted")
          indexStore.delete(pandaIndex)
          throw IndexFailedException(e.getMessage)
        }
      }
    }
  }

  override def dropIndex(index: lynx.runner.Index): Unit = {
    val handler = getIndexHandlersAgainstLynxIndex(index).getOrElse {throw IndexNotFoundException(index.toString)}
    val pandaIndex = getPandaIndexAgainstLynxIndex(index).getOrElse {throw IndexNotFoundException(index.toString)}
    if(pandaIndex.status!=IndexStatus.ready.id) throw IndexUnReadyException()
    removeCache(handler)
    indexStore.changeStatus(pandaIndex, IndexStatus.deleting.id)
    handler.destroy()
    indexStore.delete(pandaIndex)
    logger.info(s"Index $index has been dropped")
  }

  override def indexes: Array[lynx.runner.Index] = ??? //TODO should call this directly instead of calling indexHandleDict
}

case class IndexDuplicatedException(message: String) extends  Exception (message)
case class IndexNotFoundException(message: String="") extends  Exception (message)
case class IndexFailedException(message: String) extends  Exception (message)
case class IndexUnReadyException(message: String="") extends  Exception (message)