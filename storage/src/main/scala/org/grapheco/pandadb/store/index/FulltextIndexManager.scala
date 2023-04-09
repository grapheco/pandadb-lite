package org.grapheco.pandadb.store.index
import org.grapheco.lynx
import org.grapheco.lynx.types.structural.{LynxNodeLabel, LynxPropertyKey}
import org.grapheco.pandadb.store.node.NodeStoreSPI
import org.grapheco.pandadb.util.Logging
import org.opencypher.v9_0.util.LabelId

import scala.collection.mutable.{Map, Set}
import scala.util.{Success, Failure}
import scala.concurrent.ExecutionContext.Implicits.global

class FulltextIndexManager(indexStore: IndexStore, nodeStore: NodeStoreSPI) extends lynx.runner.IndexManager with Logging{
  private val indexHandlerDict: Map[IndexHandler, (LynxNodeLabel, collection.immutable.Set[LynxPropertyKey])] = Map()
  private val indexHandlerDict4Search: Map[(LynxNodeLabel, LynxPropertyKey), Set[IndexHandler]] = Map()
  private val lynxIndexCache: Map[lynx.runner.Index, (String, IndexHandler)] = Map()
  private val indexHitCache: Map[(Seq[LynxNodeLabel], collection.immutable.Set[LynxPropertyKey]), Option[(IndexHandler, LynxNodeLabel,  collection.immutable.Set[LynxPropertyKey])]] = Map()

  implicit def index2LynxIndex(index: Index): lynx.runner.Index = {
    val lynxLabelOption = nodeStore.getLabelName(index.labelId).map(LynxNodeLabel)
    if (lynxLabelOption.isEmpty) throw new IndexInfeasibleException(s"index2LynxIndex: no labelId ${index.labelId}")
    val lynxProperties = index.propertyIds.map { id => nodeStore.getPropertyKeyName(id).map(LynxPropertyKey) }
    if (lynxProperties.filter(_.isEmpty).nonEmpty) throw new IndexInfeasibleException(s"index2LynxIndex: propertyId missing")
    lynx.runner.Index(lynxLabelOption.get, lynxProperties.map(_.get))
  }

  implicit def lynxIndex2Index(index: lynx.runner.Index): Index = {
    val labelIdOption = nodeStore.getLabelId(index.labelName.value).map(LabelId(_))
    if (labelIdOption.isEmpty) throw new IndexInfeasibleException(s"lynxIndex2Index: no labelName ${index.labelName}")
    val ids = index.properties.map(propertyKey => nodeStore.getPropertyKeyId(propertyKey.value))
    if (ids.filter(_.isEmpty).nonEmpty) throw new IndexInfeasibleException(s"lynxIndex2Index: propertyName missing")
    Index(getLynxIndexName(index), labelIdOption.get, ids.map(_.get), collection.immutable.Map {
      "driver" -> getLynxIndexDriverName(index)
    })
  }

  private def putItems2Dict4Search(index: Index, handle: IndexHandler) = {
    index.properties.map(p => {
      indexHandlerDict4Search.get(index.labelName, p).getOrElse {
        val s = Set[IndexHandler]()
        indexHandlerDict4Search.put((index.labelName, p), s)
        s
      }.add(handle)
    })
  }

  indexStore.allIndexes.map{index => {
    val handle = getIndexHandler(index)
    indexHandlerDict.put(handle, (index.labelName, index.properties))
    putItems2Dict4Search(index, handle)
  }}

  private def getIndexHandler(index: Index): IndexHandler = {
    val driverClassName = s"${this.getClass.getPackageName}.${index.metaData.get("driver").get.asInstanceOf[String]}"
    val driver = Class.forName(driverClassName).getDeclaredConstructor().newInstance().asInstanceOf[IndexHandler]
    driver.open(index, nodeStore)
  }

  //TODO remove after lynx add index name
  private def getLynxIndexName(index: lynx.runner.Index) = {
    s"${index.labelName.value}-${index.properties.map(_.value).toArray.sorted.mkString("-")}"
  }

  //TODO remove after lynx add index driver name
  private def getLynxIndexDriverName(index: lynx.runner.Index) = {
    "NativeFulltextIndexHandler"
  }

  private def find1stIndexHandler(labels: Seq[LynxNodeLabel], properties: collection.immutable.Set[LynxPropertyKey]): Option[IndexHandler] = {
    labels.foreach(l => properties.foreach(p => {
        val trial = indexHandlerDict4Search.get(l, p)
        if (trial.nonEmpty) {
          return trial.get.headOption
        }
      }))
    None
  }

  private def findOptimalIndexHandler(labels: Seq[LynxNodeLabel], properties: collection.immutable.Set[LynxPropertyKey]): Option[IndexHandler] = {
    val handlers = labels.flatMap{l => properties.map{p => indexHandlerDict4Search.get(l, p).getOrElse(Set())}.flatten}.groupBy(h => h).mapValues(_.size)
    logger.debug(s"get handlers ${handlers}")
    if (handlers.nonEmpty)
      Option(handlers.maxBy(_._2)._1)
    else
      None
  }

  def findIndexHandler(labels: Seq[LynxNodeLabel], properties: collection.immutable.Set[LynxPropertyKey], isOptimal: Boolean = false): Option[(IndexHandler, LynxNodeLabel, collection.immutable.Set[LynxPropertyKey])] = {
    val option = indexHitCache.get(labels, properties)
    if (option.nonEmpty) return option.get
    val newOption = {
      if(isOptimal)
        findOptimalIndexHandler(labels, properties)
      else
        find1stIndexHandler(labels, properties)
    }.map(h => {
      val item = indexHandlerDict.get(h).get
      (h, item._1, item._2.intersect(properties))
    })
    indexHitCache.put((labels, properties), newOption)
    newOption
  }

  override def createIndex(index: lynx.runner.Index): Unit = {
    if (indexHandlerDict.filter(_._2 ==  (index.labelName, index.properties)).nonEmpty)
      throw new IndexDuplicatedException(s"cannot create multi indexes on the same label-props combination")
    val name = getLynxIndexName(index)
    if (lynxIndexCache.filter(_._2._1 == name).nonEmpty)
      throw new IndexDuplicatedException(s"cannot create indexes with a same name")
    val handler = getIndexHandler(index)
    handler.indexBatchAync(nodeStore.getNodesByLabel(index.labelId)).onComplete{
      case Success(result) => {
        indexStore.add(index)
        indexHandlerDict.put(handler, (index.labelName, index.properties))
        putItems2Dict4Search(index, handler)
        indexHitCache.filter(pair => pair._1._1.contains(index.labelName)).foreach { pair =>
          indexHitCache.remove(pair._1)
        }
        logger.debug(s"Index $index building finished")
      }
      case Failure(e) => throw new IndexFailedException(s"Index $index building failed: $e")
    }
  }

  override def dropIndex(index: lynx.runner.Index): Unit = {
    if (lynxIndexCache.get(index).isEmpty) throw new IndexNotFoundException()
    indexStore.delete(index)
    val handler = indexHandlerDict.filter(_._2 == (index.labelName, index.properties)).head._1
    indexHandlerDict4Search.filter(_._2.contains(handler)).foreach{ pair =>
      indexHandlerDict4Search.remove(pair._1)
    }
    indexHitCache.filter(_._2.filter(_._1 == handler).nonEmpty).foreach { pair =>
      indexHitCache.remove(pair._1)
    }
    handler.close()
    handler.destroy()
  }

  override def indexes: Array[lynx.runner.Index] = { //TODO should call this directly instead of calling indexHandleDict
    lynxIndexCache.keys.toArray
  }

}

case class IndexDuplicatedException(message: String) extends  Exception (message)
case class IndexNotFoundException(message: String="") extends  Exception (message)
case class IndexInfeasibleException(message: String) extends  Exception (message)
case class IndexFailedException(message: String) extends  Exception (message)