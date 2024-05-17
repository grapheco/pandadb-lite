package org.grapheco.pandadb.importer

import com.fasterxml.jackson.databind.JsonSerializable.Base
import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.blob.{BlobIdGenerator, BlobWithId, SBlobPointer, Sblob}
import org.grapheco.pandadb.serializer.{BaseSerializer, NodeSerializer}
import org.grapheco.pandadb.store.blob.BlobStoreAPI
import org.grapheco.pandadb.store.meta.TypeManager.PropertyId
import org.grapheco.pandadb.serializer.SpecialID._
import org.grapheco.pandadb.store.storage.KeyValueDB
import org.rocksdb.{ColumnFamilyHandle, WriteBatch, WriteOptions}

import java.io.File
import java.util.concurrent.ConcurrentHashMap
import scala.collection.convert.ImplicitConversions._
import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration.Duration
import scala.concurrent.{Await, Future}

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 10:20 2021/1/15
 * @Modified By:
 */
class SingleNodeFileImporter(file: String, importCmd: ImportCmd, globalArgs: GlobalArgs) extends SingleFileImporter {


  var fileLabels: String = ""
  override val csvFile: File = {
    if(file.contains("=")){
      fileLabels = file.split("=")(0)
      new File(file.split("=")(1))
    }else{
      new File(file)
    }
  }
  override val cmd: ImportCmd = importCmd
  override val importerFileReader: ImporterFileReader = new ImporterFileReader(csvFile, importCmd.delimeter)
  override val headLine: Array[String] = importerFileReader.getHead.getAsArray
  override val idIndex: Int = {
    val columnID = headLine.indexWhere(item => item.contains(":ID"))
    if (columnID == -1) throw new Exception(s"no `:ID` column specify in ${csvFile.getName} file")
    columnID
  }
  var relLabel = ""
  if(headLine(idIndex).contains("(")){
    relLabel = headLine(idIndex).split("\\(")(1).replace(")","")
  }
  override val labelIndex: Int = headLine.indexWhere(item => item.contains(":LABEL"))
  override val estLineCount: Long = estLineCount(csvFile)
  override val taskCount: Int = globalArgs.coreNum/4

  override val propHeadMap: Map[Int, (Int, String)] = {
    headLine.zipWithIndex.map(item => {
      if(item._2 == idIndex || item._2 == labelIndex){
        if(item._1.split(":")(0).length == 0) {
          (-1, (-1, ""))
        } else {
          val pair = item._1.split(":")
          if(pair(0)=="") throw new Exception(s"Missed property name in column ${item._2}.")
          val propId = PDBMetaData.getPropId(pair(0))
          val propType = "string"
          (item._2, (propId, propType))
        }
      } else {
        val pair = item._1.split(":")
        val propId = PDBMetaData.getPropId(pair(0))
        val propType = {
          if (pair.length == 2) pair(1).toLowerCase()
          else "string"
        }
        (item._2, (propId, propType))
      }
    }).toMap.filter(item => item._1 > -1)
  }


  val nodeDB = globalArgs.nodeDB
  val nodeLabelDB = globalArgs.nodeLabelDB
  val nodeIdDBs = globalArgs.nodeIdMapStore.arrayDB

  val innerFileNodeCountByLabel: ConcurrentHashMap[Int, Long] = new ConcurrentHashMap[Int, Long]()
  val estNodeCount = globalArgs.estNodeCount
  lazy private val blobStore = new BlobStoreAPI(globalArgs.unstructuredDB, globalArgs.arrayBlobDB)
  val writeOptions: WriteOptions = new WriteOptions()
  writeOptions.setDisableWAL(true)
  writeOptions.setIgnoreMissingColumnFamilies(true)
  writeOptions.setSync(false)

  override protected def _importTask(taskId: Int): Boolean = {
    val innerTaskNodeCountByLabel: mutable.HashMap[Int, Long] = new mutable.HashMap[Int, Long]()
    val nodeBatch = new WriteBatch()
    val labelBatch = new WriteBatch()
    //    val nodeIdBath = new ArrayBuffer[WriteBatch]()
    val nodeIdDBMapBath: Array[(KeyValueDB, WriteBatch)] = nodeIdDBs.map(db => (db, new WriteBatch()))

    while (importerFileReader.notFinished) {
      val batchData = importerFileReader.getLines
      batchData.foreach(line => try{
        val lineArr = line.getAsArray
        val node = _wrapNode(lineArr)
        val sblobs = new mutable.HashMap[Int, Array[Blob]]()
        val blobs = new mutable.HashMap[PropertyId,Array[BlobWithId]]()
        val propsWithBlobId: Map[Int, Any] = node._3.map{
          case (propId,propValue)=>
            propValue match {
              case blobImpl: Blob => {
                if(blobImpl.streamSource==null){
                  (propId,"")
                }else{
                  val blobId = BlobIdGenerator.generateBlobId(blobImpl)
                  val blobWithId: BlobWithId = BlobWithId(blobId, blobImpl)
                  blobs.put(propId, Array(blobWithId))
                  (propId, blobWithId)
                }
              }
              case blobImplArr: Array[Blob] => {
                val blobWithIds: Array[BlobWithId] = blobImplArr.map(item => BlobWithId(BlobIdGenerator.generateBlobId(item), item))
                blobs.put(propId, blobWithIds)
                (propId, blobWithIds)
              }
              case sblob:Sblob => {
                sblobs.put(propId,sblob.blobs)
                (propId,SBlobPointer)
              }
              case _=>(propId,propValue)
            }
        }
        if (blobs.nonEmpty) {
          blobStore.putBlobs(node._1, blobs.flatMap(_._2))
        }
        if(sblobs.nonEmpty){
          blobStore.putSblobs(node._1,generateSBlobStream((node._1,sblobs.toMap)))
        }
        node._2.foreach(label=>{
          val index = Math.abs(node._4.hashCode)%4
          nodeIdDBMapBath(index)._2.put(globalArgs.nodeIdMapStore.encodeKey(label, node._4), globalArgs.nodeIdMapStore.encodeValue(node._1))
          _countMapAdd(innerTaskNodeCountByLabel, label, 1L)
          labelBatch.put(NodeSerializer.encodeNodeLabelKey(node._1, label), Array.emptyByteArray)
          val shardKey = NodeSerializer.encodeShardKey(label)
          val cfHandler = nodeDB.getCFHandler(shardKey).asInstanceOf[ColumnFamilyHandle]
          nodeBatch.put(cfHandler, NodeSerializer.encodeNodeKey(node._1,PROP_LABEL_ID), BaseSerializer.encodeAny(node._2))
          node._3.foreach(kv=>{
            nodeBatch.put(cfHandler, NodeSerializer.encodeNodeKey(node._1,kv._1), BaseSerializer.encodeAny(kv._2))
          })
        })
      }
      catch {
        case e:Exception => {
          logger.info(line.getAsString)
          e.printStackTrace()
        }
      }
      )
      val f1: Future[Unit] = Future{nodeDB.write(writeOptions, nodeBatch)}
      val f2: Future[Unit] = Future{nodeLabelDB.write(writeOptions, labelBatch)}
      val f3: Future[Unit] = Future{nodeIdDBMapBath.foreach(x=>x._1.write(writeOptions, x._2))}
      Await.result(f1, Duration.Inf)
      Await.result(f2, Duration.Inf)
      Await.result(f3, Duration.Inf)

      nodeBatch.clear()
      labelBatch.clear()
      nodeIdDBMapBath.foreach(_._2.clear())
      globalArgs.importerStatics.nodePropCountAddBy(batchData.length*propHeadMap.size)
      propHeadMap.foreach(kv=>globalArgs.importerStatics.nodePropCountByNameAdd(kv._2._1, batchData.length))
    }

    innerTaskNodeCountByLabel.foreach(kv => _countMapAdd(innerFileNodeCountByLabel, kv._1, kv._2))
    val f1: Future[Unit] = Future{nodeDB.flush()}
    val f2: Future[Unit] = Future{nodeLabelDB.flush()}
    val f3: Future[Unit] = Future{nodeIdDBs.foreach(_.flush())}
    Await.result(f1, Duration.Inf)
    Await.result(f2, Duration.Inf)
    Await.result(f3, Duration.Inf)
    true
  }

  private def _wrapNode(lineArr: Array[String]): (Long, Array[Int], Map[Int, Any], String) = {
    val id = globalArgs.importerStatics.nodeCountAddBy(1L)
    val labelNodeId = lineArr(idIndex).replace("\"","")
    val labels: Array[String] = {
      if (labelIndex == -1){
        (relLabel.split(":")++fileLabels.split(":")).distinct
      }
      else{
        (lineArr(labelIndex).split(":")++relLabel.split(":")++fileLabels.split(":")).distinct
      }
    }.filter(label=>label!="")
    val labelIds: Array[Int] = labels.map(label => PDBMetaData.getLabelId(label))
    val propMap: Map[Int, Any] = _getPropMap(lineArr, propHeadMap)
    (id, labelIds, propMap, labelNodeId)
  }

  override protected def _commitInnerFileStatToGlobal(): Boolean = {
    innerFileNodeCountByLabel.foreach(kv => globalArgs.importerStatics.nodeLabelCountAdd(kv._1, kv._2))
    true
  }
}
