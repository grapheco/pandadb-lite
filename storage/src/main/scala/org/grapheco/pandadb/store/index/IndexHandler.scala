package org.grapheco.pandadb.store.index

import org.apache.commons.io.FileUtils
import org.grapheco.lynx
import org.grapheco.lynx.types.structural.{LynxNodeLabel, LynxPropertyKey}
import org.grapheco.pandadb.serializer.KeyConverter.PropertyId
import org.grapheco.pandadb.store.node.{NodeStoreSPI, StoredNodeWithProperty}
import org.grapheco.pandadb.util.Logging

import java.io.File
import scala.collection.mutable.ArrayBuffer

trait IndexHandler {

//  def indexBatch(nodes: Iterator[StoredNodeWithProperty], forExactlySearch: Boolean = false)

  def getPropId: PropertyId

  def indexBatch(kvs: Iterator[(Array[Byte], Long)], forExactlySearch: Boolean = false)

  def indexNode(kv: (Array[Byte], Long), forExactlySearch: Boolean = false)

  def updateIndex(value: Array[Byte], nodeId: Long, newValue: Array[Byte])

  def deleteIndex(array: Array[Byte], nodeId: Long)

  def search(terms: Map[String, Any]): Iterator[Long]

  def open(index: PandadbIndex, path: String, shardsNum: Int = 4): IndexHandler

  def close()

  def destroy()
}

trait IndexHandlerCache extends Logging {

  import scala.collection.mutable.{Map, Set}
  import scala.concurrent.ExecutionContext.Implicits.global
  import scala.concurrent.duration.Duration
  import scala.concurrent.{Await, Future}
  protected var nodeStore: NodeStoreSPI = _
  protected var indexingQueue = Future(0)

  private val indexHandlerDict: Map[IndexHandler, (LynxNodeLabel, collection.immutable.Set[LynxPropertyKey], PandadbIndex)] = Map()
  private val indexHandlerDict4Search: Map[(LynxNodeLabel, LynxPropertyKey), Set[IndexHandler]] = Map()
  private val indexOfLabelCache: Map[String, Set[IndexHandler]] = Map()
  private val indexHitCache: Map[(Seq[LynxNodeLabel], collection.immutable.Set[LynxPropertyKey]), Option[(IndexHandler, LynxNodeLabel, collection.immutable.Set[LynxPropertyKey])]] = Map()

  //TODO remove after lynx add index name
  protected def getLynxIndexName(index: lynx.runner.Index) = {
    s"${index.labelName.value}-${index.properties.map(_.value).toArray.sorted.mkString("-")}"
  }

  //TODO remove after lynx add index driver name
  protected def getLynxIndexDriverName(index: lynx.runner.Index) = {
    "NativeFulltextIndexHandler"
  }
  implicit def index2LynxIndex(index: PandadbIndex): lynx.runner.Index = {
    val label = nodeStore.getLabelName(index.labelId).getOrElse(throw new Exception(s"index2LynxIndex: no labelId ${index.labelId}"))
    val lynxProperties = index.propertyIds.map{ id => nodeStore.getPropertyKeyName(id).getOrElse(throw new Exception(s"index2LynxIndex: propertyId $id missing")) } map LynxPropertyKey
    lynx.runner.Index(LynxNodeLabel(label), lynxProperties)
  }

  private def putIndexHandlerDict4Search(index: PandadbIndex, handler: IndexHandler) = {
    index.properties.foreach(p => {
      indexHandlerDict4Search.get(index.labelName, p).getOrElse {
        val s = Set[IndexHandler]()
        indexHandlerDict4Search.put((index.labelName, p), s)
        s
      }.add(handler)
    })
  }

  private def removeIndexHandlerDict4Search(handler: IndexHandler) = {
    val toBeRemoved = indexHandlerDict4Search.filter(_._2.contains(handler)).foreach {pair => {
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

  def initPandaDBIndexHandler(pandaIndex: PandadbIndex, indexStoreAPI: IndexTransaction): IndexHandler = {
    new NativePandaDBIndexHandler(indexStoreAPI).open(pandaIndex)
  }

  def initIndexHandler(index: PandadbIndex, parentPath: String): IndexHandler = {
    val driverClassName = s"${this.getClass.getPackage.getName}.${index.driver}"
    val driver = Class.forName(driverClassName).getDeclaredConstructor().newInstance().asInstanceOf[IndexHandler]
    val path = s"$parentPath/${index.id}"
    logger.debug(s"initializing $index handler from $path")
    val handler = driver.open(index, path)
    indexHandlerDict.put(handler, (index.labelName, index.properties, index))
    logger.debug(s"$index handler init finished")
    handler
  }

  private def deleteIndexData(indexMetaStore: IndexMetaStoreAPI, index: PandadbIndex, parentPath: String) = {
    val fileDir = new File(s"$parentPath/${index.id}")
    if (fileDir.exists()) FileUtils.deleteDirectory(fileDir)
    indexMetaStore.delete(index)
    logger.warn(s"$index deleted!")
  }

  def putCache(handler: IndexHandler, index: PandadbIndex) = this.synchronized {
    indexHitCache.filter(pair => pair._1._1.contains(index.labelName)).foreach { pair =>
      indexHitCache.remove(pair._1)
    }
    putIndexOfLabelCache(index.labelName, handler)
    putIndexHandlerDict4Search(index, handler)
    indexHandlerDict.put(handler, (index.labelName, index.properties, index))
  }

  def removeCache(handler: IndexHandler): Unit = {
    removeIndexHitCache(handler)
    removeIndexOfLabelCache(handler)
    removeIndexHandlerDict4Search(handler)
    indexHandlerDict.remove(handler)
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
    val newLabels = new ArrayBuffer[LynxNodeLabel]()
    if(labels.isEmpty)(
      indexHandlerDict4Search.keys.foreach(x=>{
        if(properties.contains(x._2)){
          newLabels.append(x._1)
        }
      })
    )else{
      newLabels.++=(labels)
    }
    val handlers = newLabels.flatMap { l => properties.map { p => indexHandlerDict4Search.get(l, p).getOrElse(Set()) }.flatten }.groupBy(h => h).mapValues(_.size)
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

  def getIndexHandlersAgainstLynxIndex(index: lynx.runner.Index): Option[IndexHandler] = {
    val name = getLynxIndexName(index)
    indexHandlerDict.filter{item => {
      (item._2._1 == index.labelName && item._2._2 == index.properties) || item._2._3.id == name
    }}.map(_._1).headOption
  }

  def getPandaIndexAgainstLynxIndex(index: lynx.runner.Index): Option[PandadbIndex] = {
    indexHandlerDict.filter { item => {
      (item._2._1 == index.labelName && item._2._2 == index.properties)
    }
    }.map(_._2._3).headOption
  }

  def initCache(indexStoreAPI: IndexTransaction): Unit ={
    val indexMetaStore = indexStoreAPI.getIndexMetaStore()
    indexMetaStore.getAll().foreach { index => {
      if (index.status == IndexStatus.indexing.id) {
        logger.warn(s"deleting censored indexing $index")
        deleteIndexData(indexMetaStore, index, nodeStore.getDBPath())
        indexMetaStore.delete(index)
      } else if (index.status == IndexStatus.deleting.id) {
        logger.warn(s"deleting legacy $index")
        deleteIndexData(indexMetaStore, index, nodeStore.getDBPath())
        indexMetaStore.delete(index)
      } else if (index.status == IndexStatus.ready.id) {
        var h: IndexHandler = null
        if(index.driver=="NativeFulltextIndexHandler"){
          h = initIndexHandler(index, nodeStore.getDBPath())
        }else if (index.driver=="NativePandaDBIndexHandler"){
          h = initPandaDBIndexHandler(index, indexStoreAPI)
        }else{
          throw new Exception("No matching index driver")
        }
        putCache(h, index)
        logger.info(s"$index loaded!")
      } else {
        throw new Exception(s"unknown $index")
      }
    }
    }
  }

  def close(): Unit = {
    if(!indexingQueue.isCompleted){
      logger.warn(s"waiting for indexing to finish!")
      Await.ready(indexingQueue, Duration.Inf)
    }
    indexHandlerDict.foreach{item => {
      if(item._2._3.status==IndexStatus.ready.id) removeCache(item._1)
      item._1.close()
    }}
    logger.info(s"index handler cache closed!")
  }

}