package org.grapheco.pandadb.store.index

import org.grapheco.pandadb.util.Logging
import org.grapheco.pandadb.store.node.{NodeStoreSPI, StoredNodeWithProperty}

import scala.concurrent.Future
import org.grapheco.lynx
import org.grapheco.lynx.types.structural.{LynxNodeLabel, LynxPropertyKey}


trait IndexHandler{

  def getIndexName(): String

  def indexBatchAsync(nodes: Iterator[StoredNodeWithProperty], forExactlySearch:Boolean): Future[Boolean]

  def indexNode(node: StoredNodeWithProperty, forExactlySearch: Boolean)

  def search(terms: Map[String, String]): Iterator[StoredNodeWithProperty]

  def open(index: Index, nodeStore: NodeStoreSPI): IndexHandler

  def close()

  def destroy()
}

trait IndexHandlerCache extends Logging {

  import scala.collection.mutable.{Map, Set}
  protected val nodeStore: NodeStoreSPI
  //Map[IndexHandler, (LynxNodeLabel, Set[LynxPropertyKey], isUnderBuilding)]
  private val indexHandlerDict: Map[IndexHandler, (LynxNodeLabel, collection.immutable.Set[LynxPropertyKey], Boolean)] = Map()
  private val indexHandlerDict4Search: Map[(LynxNodeLabel, LynxPropertyKey), Set[IndexHandler]] = Map()
  private val indexOfLabelCache: Map[String, Set[IndexHandler]] = Map()
  private val indexHitCache: Map[(Seq[LynxNodeLabel], collection.immutable.Set[LynxPropertyKey]), Option[(IndexHandler, LynxNodeLabel, collection.immutable.Set[LynxPropertyKey])]] = Map()

  //TODO remove after lynx add index name
  private def getLynxIndexName(index: lynx.runner.Index) = {
    s"${index.labelName.value}-${index.properties.map(_.value).toArray.sorted.mkString("-")}"
  }

  //TODO remove after lynx add index driver name
  private def getLynxIndexDriverName(index: lynx.runner.Index) = {
    "NativeFulltextIndexHandler"
  }
  implicit def index2LynxIndex(index: Index): lynx.runner.Index = {
    val label = nodeStore.getLabelName(index.labelId).getOrElse(throw new Exception(s"index2LynxIndex: no labelId ${index.labelId}"))
    val lynxProperties = index.propertyIds.map{ id => nodeStore.getPropertyKeyName(id).getOrElse(throw new Exception(s"index2LynxIndex: propertyId $id missing")) } map LynxPropertyKey
    lynx.runner.Index(LynxNodeLabel(label), lynxProperties)
  }

  implicit def lynxIndex2Index(index: lynx.runner.Index): Index = {
    val labelId: Int = nodeStore.getLabelId(index.labelName.value).getOrElse(throw new Exception(s"lynxIndex2Index: no labelName ${index.labelName}"))
    val ids = index.properties.map(propertyKey => nodeStore.getPropertyKeyId(propertyKey.value).getOrElse(throw new Exception(s"lynxIndex2Index: propertyName $propertyKey missing")))
    Index(getLynxIndexName(index), labelId, ids, collection.immutable.Map {
      "driver" -> getLynxIndexDriverName(index)
    })
  }

  private def putIndexHandlerDict4Search(index: Index, handler: IndexHandler) = {
    index.properties.foreach(p => {
      indexHandlerDict4Search.get(index.labelName, p).getOrElse {
        val s = Set[IndexHandler]()
        indexHandlerDict4Search.put((index.labelName, p), s)
        s
      }.add(handler)
    })
  }

  private def removeIndexHandlerDict4Search(handler: IndexHandler) = {
    val toBeRemoved = indexHandlerDict4Search.filter(_._2.contains(handler))
    if (toBeRemoved.isEmpty) throw new Exception(s"removeIndexHandlerDict4Search of 404 index")
    toBeRemoved.foreach { pair => {
      pair._2.remove(handler)
      if (pair._2.isEmpty) indexHandlerDict4Search.remove(pair._1)
    }
    }
  }

  private def putIndexOfLabelCache(label: LynxNodeLabel, handler: IndexHandler) = {
    indexOfLabelCache.get(label.value).getOrElse {
      val s = Set[IndexHandler]()
      indexOfLabelCache.put(label.value, s)
      s
    }.add(handler)
  }

  private def removeIndexOfLabelCache(handler: IndexHandler) = {
    indexOfLabelCache.foreach { c => {
      c._2.remove(handler)
      if (c._2.isEmpty) indexOfLabelCache.remove(c._1)
    }}
  }

  private def removeIndexHitCache(handler: IndexHandler) = {
    indexHitCache.filter(_._2.filter(_._1 == handler).nonEmpty).foreach { pair =>
      indexHitCache.remove(pair._1)
    }
  }

  def initIndexHandler(index: Index): IndexHandler = {
    val driverClassName = s"${this.getClass.getPackageName}.${index.metaData.get("driver").get.asInstanceOf[String]}"
    val driver = Class.forName(driverClassName).getDeclaredConstructor().newInstance().asInstanceOf[IndexHandler]
    val handler = driver.open(index, nodeStore)
    indexHandlerDict.put(handler, (index.labelName, index.properties, false))
    handler
  }

  def putCache(handler: IndexHandler, index: Index) = {
    indexHandlerDict.put(handler, (index.labelName, index.properties, true))
    putIndexHandlerDict4Search(index, handler)
    putIndexOfLabelCache(index.labelName, handler)
    indexHitCache.filter(pair => pair._1._1.contains(index.labelName)).foreach { pair =>
      indexHitCache.remove(pair._1)
    }
  }

  def removeCache(handler: IndexHandler): Unit = {
    indexHandlerDict.remove(handler)
    removeIndexHandlerDict4Search(handler)
    removeIndexOfLabelCache(handler)
    removeIndexHitCache(handler)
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
    val handlers = labels.flatMap { l => properties.map { p => indexHandlerDict4Search.get(l, p).getOrElse(Set()) }.flatten }.groupBy(h => h).mapValues(_.size)
    logger.debug(s"get handlers ${handlers}")
    if (handlers.nonEmpty)
      Option(handlers.maxBy(_._2)._1)
    else
      None
  }

  def findIndexHandler(labels: Seq[LynxNodeLabel], properties: collection.immutable.Set[LynxPropertyKey], isOptimal: Boolean): Option[(IndexHandler, LynxNodeLabel, collection.immutable.Set[LynxPropertyKey])] = {
    val option = indexHitCache.get(labels, properties)
    if (option.nonEmpty) return option.get
    val newOption = {
      if (isOptimal)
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


  def getIndexHandlerOfLabels(labels: Seq[String]): Seq[IndexHandler] = {
    labels.flatMap(l => indexOfLabelCache.get(l).getOrElse(Set())) // TODO return set if allow indices span multiple labels.
  }

  def checkIndexHandlersAgainstIndex(index: lynx.runner.Index): Iterable[IndexHandler] = {
    val name = getLynxIndexName(index)
    indexHandlerDict.filter{item => {
      (item._2._1 == index.labelName && item._2._2 == index.properties) || item._1.getIndexName() == name
    }}.map(_._1)
  }

  def initCache(indexStore: IndexStore): Unit = indexStore.allIndexes.foreach{index => {
    val h = initIndexHandler(index)
    putCache(h, _)
  }}

  def close(): Unit = {
    indexHandlerDict.foreach(_._1.close())
  }

}

case class HandlerOpenException(e: String) extends Exception