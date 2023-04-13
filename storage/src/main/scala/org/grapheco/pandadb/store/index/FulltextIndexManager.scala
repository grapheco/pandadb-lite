package org.grapheco.pandadb.store.index
import org.grapheco.lynx
import org.grapheco.pandadb.store.node.NodeStoreSPI
import scala.util.{Failure, Success}
import scala.concurrent.ExecutionContext.Implicits.global

class FulltextIndexManager(indexStore: IndexStore, _nodeStore: NodeStoreSPI) extends lynx.runner.IndexManager with IndexHandlerCache {

  initCache(indexStore)

  override protected val nodeStore: NodeStoreSPI = _nodeStore

  override def createIndex(index: lynx.runner.Index): Unit = {
    if (checkIndexHandlersAgainstIndex(index).nonEmpty) {
      logger.error(s"$IndexDuplicatedException, ${index.toString}")
      throw IndexDuplicatedException(index.toString)
    }
    val handler = try {initIndexHandler(index)} catch {
      case e: HandlerOpenException => {logger.error(e.toString) ;throw e}
    }
    logger.debug(s"$index handler init finished")
//    Thread.sleep(1000)
    handler.indexBatchAsync(nodeStore.getNodesByLabel(index.labelId), true).onComplete {
      case Success(result) => {
        indexStore.add(index)
        putCache(handler, index)
        logger.info(s"Index $index building finished")
      }
      case Failure(e) => {
        val err = s"Index $index building failed: $e"
        logger.error(err)
        handler.destroy()
        throw IndexFailedException(err)
      }
      }
  }

  override def dropIndex(index: lynx.runner.Index): Unit = {
    val handler = checkIndexHandlersAgainstIndex(index).headOption.getOrElse{throw IndexNotFoundException(index.toString)}
    removeCache(handler)
    handler.close()
    handler.destroy()
    indexStore.delete(index)
  }

  override def indexes: Array[lynx.runner.Index] = ??? //TODO should call this directly instead of calling indexHandleDict
}

case class IndexDuplicatedException(message: String) extends  Exception (message)
case class IndexNotFoundException(message: String="") extends  Exception (message)
case class IndexFailedException(message: String) extends  Exception (message)