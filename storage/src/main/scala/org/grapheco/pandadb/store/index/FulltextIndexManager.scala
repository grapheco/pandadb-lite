package org.grapheco.pandadb.store.index
import org.grapheco.lynx
import org.grapheco.pandadb.store.node.NodeStoreSPI

class FulltextIndexManager(indexStore: IndexStore, _nodeStore: NodeStoreSPI) extends lynx.runner.IndexManager with IndexHandlerCache {

  nodeStore = _nodeStore

  initCache(indexStore)

  import scala.util.{Failure, Success}
  import scala.concurrent.ExecutionContext.Implicits.global

  private def lynxIndex2PandaIndex(index: lynx.runner.Index, status: Int) = {
    val labelId: Int = nodeStore.getLabelId(index.labelName.value).getOrElse(throw new Exception(s"lynxIndex2Index: no labelName ${index.labelName}"))
    val ids = index.properties.map(propertyKey => nodeStore.getPropertyKeyId(propertyKey.value).getOrElse(throw new Exception(s"lynxIndex2Index: propertyName $propertyKey missing")))
    Index(getLynxIndexName(index), labelId, ids, status, getLynxIndexDriverName(index))
  }

  override def createIndex(index: lynx.runner.Index): Unit = this.synchronized {
    if (checkIndexHandlersAgainstIndex(index).nonEmpty) {
      throw IndexDuplicatedException(index.toString)
    }
    val pandaIndex = lynxIndex2PandaIndex(index, IndexStatus.indexing.id)
    indexStore.add(pandaIndex)
    val handler = initIndexHandler(pandaIndex, nodeStore.getDBPath())
    indexingQueue = indexingQueue andThen {
      case Success(result) => {
        handler.indexBatch(nodeStore.getNodesByLabel(pandaIndex.labelId), true)
        putCache(handler, indexStore.changeStatus(pandaIndex, IndexStatus.ready.id))
        logger.info(s"Index $index building finished")
      }
      case Failure(e) => {
        val err = s"Index $index building failed: $e"
        logger.error(err)
        removeCache(handler)
        handler.destroy()
        indexStore.delete(pandaIndex)
        throw IndexFailedException(err)
      }
    }
  }

  override def dropIndex(index: lynx.runner.Index): Unit = {
    val handler = checkIndexHandlersAgainstIndex(index).headOption.getOrElse{throw IndexNotFoundException(index.toString)}
    removeCache(handler)
    handler.destroy()
    val pandaIndex = lynxIndex2PandaIndex(index, IndexStatus.ready.id)//TODO IndexStatus doesn't matter
    indexStore.delete(pandaIndex)
    logger.info(s"Index $index has been dropped")
  }

  override def indexes: Array[lynx.runner.Index] = ??? //TODO should call this directly instead of calling indexHandleDict
}

case class IndexDuplicatedException(message: String) extends  Exception (message)
case class IndexNotFoundException(message: String="") extends  Exception (message)
case class IndexFailedException(message: String) extends  Exception (message)