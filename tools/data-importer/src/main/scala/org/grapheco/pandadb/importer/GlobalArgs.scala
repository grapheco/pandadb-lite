package org.grapheco.pandadb.importer

import org.grapheco.pandadb.store.meta.StatisticsStoreAPI
import org.grapheco.pandadb.store.node.NodeIdMapStore
import org.grapheco.pandadb.store.storage.KeyValueDB

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import scala.collection.convert.ImplicitConversions._
import scala.collection.mutable.SortedMap

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 15:07 2021/1/20
 * @Modified By:
 */
case class GlobalArgs(coreNum: Int = Runtime.getRuntime().availableProcessors(), nodeIdMapStore: NodeIdMapStore,
                      importerStatics : ImporterStatics,
                      estNodeCount: Long, estRelCount: Long,
                      nodeDB: KeyValueDB, nodeLabelDB: KeyValueDB,
                      relationDB: KeyValueDB, inRelationDB: KeyValueDB, outRelationDB: KeyValueDB, relationTypeDB: KeyValueDB
                      , statistics: StatisticsStoreAPI, unstructuredDB: KeyValueDB)

case class ImporterStatics() {
  private val globalNodeCount: AtomicLong = new AtomicLong(0)
  private val globalRelCount: AtomicLong = new AtomicLong(0)
  private val globalNodePropCount: AtomicLong = new AtomicLong(0)
  private val globalRelPropCount: AtomicLong = new AtomicLong(0)

  private val propCountByLabel: ConcurrentHashMap[(Int, Int), Long] = new ConcurrentHashMap[(Int, Int), Long]()
  private val propCountByType: ConcurrentHashMap[(Int, Int), Long] = new ConcurrentHashMap[(Int, Int), Long]()
  private val nodePropCountByName: ConcurrentHashMap[Int, Long] = new ConcurrentHashMap[Int, Long]()
  private val relPropCountByName: ConcurrentHashMap[Int, Long] = new ConcurrentHashMap[Int, Long]()

  private val nodeCountByLabel: ConcurrentHashMap[Int, Long] = new ConcurrentHashMap[Int, Long]()
  private val relCountByType: ConcurrentHashMap[Int, Long] = new ConcurrentHashMap[Int, Long]()

  private val idMapByLabel: SortedMap[(String,Long),Long] = SortedMap()

  def putIdMap(label:String,labelId:Long,nodeId:Long): Unit ={
    idMapByLabel.put((label,labelId),nodeId)
  }
  def getNodeIdByIdMap(label:String,labelId:Long): Long ={
    idMapByLabel.get((label,labelId)).get
  }

  def getGlobalNodeCount = globalNodeCount
  def getGlobalRelCount = globalRelCount
  def getGlobalNodePropCount = globalNodePropCount
  def getGlobalRelPropCount = globalRelPropCount

  def getGlobalPropCountByLabel: Map[(Int, Int), Long] = propCountByLabel.toMap
  def getGlobalPropCountByType: Map[(Int, Int), Long] = propCountByType.toMap
  def getNodePropCount: Map[Int, Long] = nodePropCountByName.toMap
  def getRelPropCount: Map[Int, Long] = relPropCountByName.toMap

  def getNodeCountByLabel: Map[Int, Long] = nodeCountByLabel.toMap

  def getRelCountByType: Map[Int, Long] = relCountByType.toMap

  def nodeCountAddBy(count: Long): Long = globalNodeCount.addAndGet(count)

  def relCountAddBy(count: Long): Long = globalRelCount.addAndGet(count)

  def nodePropCountAddBy(count: Long): Long = globalNodePropCount.addAndGet(count)

  def relPropCountAddBy(count: Long): Long = globalRelPropCount.addAndGet(count)

  def nodeLabelCountAdd(label: Int, count: Long): Long = this.synchronized {
    if(nodeCountByLabel.toMap.contains(label)){
      val countBeforeAdd = nodeCountByLabel.get(label)
      val countAfterAdd = countBeforeAdd + count
      nodeCountByLabel.put(label, countAfterAdd)
      countAfterAdd
    } else {
      nodeCountByLabel.put(label, count)
      count
    }
  }

  def relTypeCountAdd(typeId: Int, count: Long): Long = this.synchronized {
    if(relCountByType.toMap.contains(typeId)){
      val countBeforeAdd = relCountByType.get(typeId)
      val countAfterAdd = countBeforeAdd + count
      relCountByType.put(typeId, countAfterAdd)
      countAfterAdd
    } else {
      relCountByType.put(typeId, count)
      count
    }
  }

  def propCountByLabelAdd(labelId: Int, propId: Int, count: Long) = this.synchronized {
    if (propCountByLabel.toMap.contains((labelId, propId))) {
      val countBeforeAdd = propCountByLabel.get((labelId, propId))
      val countAfterAdd = countBeforeAdd + count
      propCountByLabel.put((labelId, propId), countAfterAdd)
      countAfterAdd
    } else {
      propCountByLabel.put((labelId, propId), count)
      count
    }
  }

  def propCountByTypeAdd(typeId: Int, propId: Int, count: Long) = this.synchronized {
    if (propCountByType.toMap.contains((typeId, propId))) {
      val countBeforeAdd = propCountByType.get((typeId, propId))
      val countAfterAdd = countBeforeAdd + count
      propCountByType.put((typeId, propId), countAfterAdd)
      countAfterAdd
    } else {
      propCountByType.put((typeId, propId), count)
      count
    }
  }

  def nodePropCountByNameAdd(propId: Int, count: Long): Long = this.synchronized {
    if (nodePropCountByName.toMap.contains(propId)) {
      val countBeforeAdd = nodePropCountByName.get(propId)
      val countAfterAdd = countBeforeAdd + count
      nodePropCountByName.put(propId, countAfterAdd)
      countAfterAdd
    } else {
      nodePropCountByName.put(propId, count)
      count
    }
  }

  def relPropCountByNameAdd(propId: Int, count: Long): Long = this.synchronized {
    if (relPropCountByName.toMap.contains(propId)) {
      val countBeforeAdd = relPropCountByName.get(propId)
      val countAfterAdd = countBeforeAdd + count
      relPropCountByName.put(propId, countAfterAdd)
      countAfterAdd
    } else {
      relPropCountByName.put(propId, count)
      count
    }
  }
}