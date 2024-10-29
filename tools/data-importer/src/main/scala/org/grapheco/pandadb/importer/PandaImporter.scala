package org.grapheco.pandadb.importer

import org.grapheco.pandadb.store.meta.{DBNameMap, StatisticsStoreAPI}
import org.grapheco.pandadb.store.node.{NodeIdMapStore, NodeStoreAPI}
import org.grapheco.pandadb.store.relationship.RelationshipStoreAPI
import org.grapheco.pandadb.store.storage.RocksDBStorageFactory
import org.grapheco.pandadb.util.{Logging, TimeUtil}

import java.io.File
import java.text.SimpleDateFormat
import java.util.Date
import java.util.concurrent.{Executors, ScheduledExecutorService, TimeUnit}

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 20:20 2020/12/9
 * @Modified By:
 */
object PandaImporter extends Logging {

  val importerStatics: ImporterStatics = new ImporterStatics

  def time: String = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date)

  val nodeCountProgressLogger: Runnable = new Runnable {
    override def run(): Unit = {
      logger.info(s"${importerStatics.getGlobalNodeCount} nodes imported. $time")
    }
  }

  val relCountProgressLogger: Runnable = new Runnable {
    override def run(): Unit = {
      logger.info(s"${importerStatics.getGlobalRelCount} relations imported. $time")
    }
  }

  def main(args: Array[String]): Unit = {
    val service: ScheduledExecutorService = Executors.newSingleThreadScheduledExecutor()
    val startTime: Long = new Date().getTime
    val importCmd: ImportCmd = ImportCmd(args)

    val estNodeCount: Long = {
      importCmd.nodeFileList.map(file => {
        if(file.contains("=")){
          new File(file.split("=")(1))
        }else{
          new java.io.File(file)
        }
      }).map(file => {
        CSVIOTools.estLineCount(file)
      }).sum
    }
    val estRelCount: Long = {
      importCmd.relFileList.map(file => {
        if(file.contains("=")){
          new File(file.split("=")(1))
        }else{
          new java.io.File(file)
        }
      }).map(file => {
        CSVIOTools.estLineCount(file)
      }).sum
    }

    logger.info(s"Estimated node count: $estNodeCount.")
    logger.info(s"Estimated relation count: $estRelCount.")
    val nodeDBPath = {if(importCmd.advancdeMode) importCmd.nodeDBPath else s"${importCmd.database}/${DBNameMap.nodeDB}"}
    val nodeLabelDBPath = {if(importCmd.advancdeMode) importCmd.nodeLabelDBPath else s"${importCmd.database}/${DBNameMap.nodeLabelDB}"}
    val relationDBPath ={if(importCmd.advancdeMode) importCmd.relationDBPath else s"${importCmd.database}/${DBNameMap.relationDB}"}
    val inRelationDBPath ={if(importCmd.advancdeMode) importCmd.inRelationDBPath else s"${importCmd.database}/${DBNameMap.inRelationDB}"}
    val outRelationDBPath ={if(importCmd.advancdeMode) importCmd.outRelationDBPath else s"${importCmd.database}/${DBNameMap.outRelationDB}"}
    val relationTypeDBPath ={if(importCmd.advancdeMode) importCmd.relationTypeDBPath else s"${importCmd.database}/${DBNameMap.relationLabelDB}"}

    val nodeMetaDB = RocksDBStorage.getDB(s"${importCmd.database}/${DBNameMap.nodeMetaDB}")

    val nodeDB: RocksDBStorage = RocksDBStorage.getDB(s"${importCmd.database}/${DBNameMap.nodeDB}")
    val nodeLabelDB = RocksDBStorage.getDB(s"${importCmd.database}/${DBNameMap.nodeLabelDB}")

    val relationMetaDB = RocksDBStorage.getDB(s"${importCmd.database}/${DBNameMap.relationMetaDB}")
    val relationDB = RocksDBStorage.getDB(s"${importCmd.database}/${DBNameMap.relationDB}")
    val inRelationDB = RocksDBStorage.getDB(s"${importCmd.database}/${DBNameMap.inRelationDB}")
    val outRelationDB = RocksDBStorage.getDB(s"${importCmd.database}/${DBNameMap.outRelationDB}")
    val relationTypeDB = RocksDBStorage.getDB(s"${importCmd.database}/${DBNameMap.relationLabelDB}")

    val statisticsDB = RocksDBStorage.getDB(s"${importCmd.database}/${DBNameMap.statisticsDB}")
    val statisticsStore = new StatisticsStoreAPI(statisticsDB, null, null)
    val statistics = statisticsStore.newTransaction()


    val nodeIdMapStore = new NodeIdMapStore(s"${importCmd.database}/nodeIdMapDB/")

//    Continuous data import initialization
//    val metaDB = RocksDBStorage.getDB(s"${importCmd.database}/${DBNameMap.metaDB}")
//    PDBMetaData.init(metaDB)
//    statisticsStore.init()
//    val statistics = statisticsStore.newTransaction()
//    importerStatics.nodeCountAddBy(statistics.nodeCount)
//    importerStatics.relCountAddBy(statistics.relationCount)
//    statistics.getNodePropCountById.foreach(x=>importerStatics.nodePropCountByNameAdd(x._1,x._2))
//    statistics.getRelPropCountById.foreach(x=>importerStatics.relPropCountByNameAdd(x._1,x._2))
//    statistics.getNodeLabelCountMap.foreach(x=>importerStatics.nodeLabelCountAdd(x._1,x._2))
//    statistics.getRelationTypeCountMap.foreach(x=>importerStatics.relTypeCountAdd(x._1,x._2))

    val globalArgs = GlobalArgs(Runtime.getRuntime().availableProcessors(),nodeIdMapStore,
      importerStatics,
      estNodeCount, estRelCount,
      nodeDB, nodeLabelDB = nodeLabelDB,
      relationDB = relationDB, inRelationDB = inRelationDB,
      outRelationDB = outRelationDB, relationTypeDB = relationTypeDB, statistics
    )
    logger.info(s"Import task started. $time")
    service.scheduleAtFixedRate(nodeCountProgressLogger, 0, 30, TimeUnit.SECONDS)
    service.scheduleAtFixedRate(relCountProgressLogger, 0, 30, TimeUnit.SECONDS)

    // Import Nodes.
    importCmd.nodeFileList.foreach(file => new SingleNodeFileImporter(file, importCmd, globalArgs).importData())
    nodeDB.close()
    nodeLabelDB.close()
    logger.info(s"${importerStatics.getGlobalNodeCount} nodes imported. $time")
    logger.info(s"${importerStatics.getGlobalNodePropCount} props of node imported. $time")

    // Import Relationships
    importCmd.relFileList.foreach(file => new SingleRelationFileImporter(file, importCmd, globalArgs).importData())
    relationDB.close()
    inRelationDB.close()
    outRelationDB.close()
    relationTypeDB.close()
    nodeIdMapStore.close()

    logger.info(s"${importerStatics.getGlobalRelCount} relations imported. $time")
    logger.info(s"${importerStatics.getGlobalRelPropCount} props of relation imported. $time")

    val metaDB = RocksDBStorageFactory.getDB(s"${importCmd.database}/${DBNameMap.metaDB}")
//   Persistence of metadata information
    PDBMetaData.persist(importCmd.exportDBPath.getAbsolutePath,metaDB,nodeMetaDB,relationMetaDB)

    metaDB.close()
    nodeMetaDB.close()
    relationMetaDB.close()

    val endTime: Long = new Date().getTime
    val timeUsed: String = TimeUtil.millsSecond2Time(endTime - startTime)

    // Transfer the importerStatics into Statistics.
    importerStatics.getNodePropCount.foreach(kv => statistics.updateTask.setNodePropCountById(kv._1, kv._2))
    importerStatics.getRelPropCount.foreach(kv=> statistics.updateTask.setRelPropCountById(kv._1, kv._2))
    importerStatics.getNodeCountByLabel.foreach(kv => statistics.updateTask.setNodeLabelCount(kv._1, kv._2))
    importerStatics.getRelCountByType.foreach(kv => statistics.updateTask.setRelationTypeCount(kv._1, kv._2))
    statistics.updateTask.nodeCount = importerStatics.getGlobalNodeCount.get()
    statistics.updateTask.relationCount = importerStatics.getGlobalRelCount.get()
//  Persistence of statistical information
    statistics.commit()
    statistics.close()
    statisticsStore.close()

    logger.info(s"${importerStatics.getGlobalNodeCount} nodes imported. $time")
    logger.info(s"${importerStatics.getGlobalNodePropCount} props of node imported. $time")
    logger.info(s"${importerStatics.getGlobalRelCount} relations imported. $time")
    logger.info(s"${importerStatics.getGlobalRelPropCount} props of relation imported. $time")
    logger.info(s"Import task finished in $timeUsed")
    service.shutdown()
  }

  def onClose(): Unit = {
  }

}