package org.grapheco.pandadb.importer

import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.blob.{BlobId, BlobIdGenerator, BlobWithId, SBlobPointer, Sblob}
import org.grapheco.pandadb.serializer.NodeSerializer
import org.grapheco.pandadb.store.blob.BlobStoreAPI
import org.grapheco.pandadb.store.meta.TypeManager.PropertyId
import org.rocksdb.{WriteBatch, WriteOptions}

import java.io.File
import java.util.concurrent.ConcurrentHashMap
import scala.collection.convert.ImplicitConversions._
import scala.collection.mutable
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


  var fileLabels: String = _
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
          val propType = "long"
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

  val innerFileNodeCountByLabel: ConcurrentHashMap[Int, Long] = new ConcurrentHashMap[Int, Long]()
  val estNodeCount = globalArgs.estNodeCount
  val NONE_LABEL_ID = -1
  lazy private val blobStore = new BlobStoreAPI(globalArgs.unstructuredDB)
  val writeOptions: WriteOptions = new WriteOptions()
  writeOptions.setDisableWAL(true)
  writeOptions.setIgnoreMissingColumnFamilies(true)
  writeOptions.setSync(false)

  override protected def _importTask(taskId: Int): Boolean = {
    val innerTaskNodeCountByLabel: mutable.HashMap[Int, Long] = new mutable.HashMap[Int, Long]()
    val serializer = NodeSerializer
    val nodeBatch = new WriteBatch()
    val labelBatch = new WriteBatch()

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
        val keys: Array[(Array[Byte], Array[Byte])] = _getNodeKeys(node._1, node._2)
        val serializedNodeValue = serializer.encodeNodeWithProperties(node._1, node._2, propsWithBlobId)
        node._2.foreach(labelId => _countMapAdd(innerTaskNodeCountByLabel, labelId, 1L))
        keys.foreach(pair =>{
          nodeBatch.put(pair._1, serializedNodeValue)
          labelBatch.put(pair._2, Array.emptyByteArray)
        })

      } catch {
        case e:Exception => {
          logger.info(line.getAsString)
          throw e
        }
      })
      val f1: Future[Unit] = Future{nodeDB.write(writeOptions, nodeBatch)}
      val f2: Future[Unit] = Future{nodeLabelDB.write(writeOptions, labelBatch)}
      Await.result(f1, Duration.Inf)
      Await.result(f2, Duration.Inf)

      nodeBatch.clear()
      labelBatch.clear()
//      globalArgs.importerStatics.nodeCountAddBy(batchData.length)
      globalArgs.importerStatics.nodePropCountAddBy(batchData.length*propHeadMap.size)
      propHeadMap.foreach(kv=>globalArgs.importerStatics.nodePropCountByNameAdd(kv._2._1, batchData.length))
    }

    innerTaskNodeCountByLabel.foreach(kv => _countMapAdd(innerFileNodeCountByLabel, kv._1, kv._2))
    val f1: Future[Unit] = Future{nodeDB.flush()}
    val f2: Future[Unit] = Future{nodeLabelDB.flush()}
    Await.result(f1, Duration.Inf)
    Await.result(f2, Duration.Inf)
    true
  }

  private def _wrapNode(lineArr: Array[String]): (Long, Array[Int], Map[Int, Any]) = {
    val id = globalArgs.importerStatics.nodeCountAddBy(1L)
    val labelNodeId = lineArr(idIndex).toLong
    val labels: Array[String] = {
      if (labelIndex == -1){
        (relLabel.split(":")++fileLabels.split(":")).distinct
      }
      else{
        (lineArr(labelIndex).split(":")++relLabel.split(":")++fileLabels.split(":")).distinct
      }
    }.filter(label=>label!="")
//    labels.foreach(globalArgs.importerStatics.putIdMap(_,labelId,id))
    val labelIds: Array[Int] = labels.map(label => PDBMetaData.getLabelId(label))
    labelIds.foreach(globalArgs.nodeIdMapStore.set(_, labelNodeId, id))
    val propMap: Map[Int, Any] = _getPropMap(lineArr, propHeadMap)
    (id, labelIds, propMap)
  }

  override protected def _commitInnerFileStatToGlobal(): Boolean = {
    innerFileNodeCountByLabel.foreach(kv => globalArgs.importerStatics.nodeLabelCountAdd(kv._1, kv._2))
    true
  }

  private def _getNodeKeys(id: Long, labelIds: Array[Int]): Array[(Array[Byte], Array[Byte])] = {
    if(labelIds.isEmpty) {
      val nodeKey = NodeSerializer.encodeNodeKey(id, NONE_LABEL_ID)
      val labelKey = NodeSerializer.encodeNodeLabelKey(id, NONE_LABEL_ID)
      Array((nodeKey, labelKey))
    } else {
      labelIds.map(label => {
        val nodeKey = NodeSerializer.encodeNodeKey(id, label)
        val labelKey = NodeSerializer.encodeNodeLabelKey(id, label)
        (nodeKey, labelKey)
      })
    }
  }
}
