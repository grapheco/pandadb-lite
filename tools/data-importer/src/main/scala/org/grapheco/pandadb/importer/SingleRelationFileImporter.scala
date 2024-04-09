package org.grapheco.pandadb.importer

import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.blob.{BlobIdGenerator, BlobWithId, SBlobPointer, Sblob}
import org.grapheco.pandadb.serializer.{BaseSerializer, RelationshipSerializer}
import org.grapheco.pandadb.store.meta.TypeManager.PropertyId
import org.rocksdb.{WriteBatch, WriteOptions}
import org.grapheco.pandadb.store.blob.BlobStoreAPI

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
 * @Date: Created in 21:18 2021/1/15
 * @Modified By:
 */
class SingleRelationFileImporter(file: String, importCmd: ImportCmd, globalArgs: GlobalArgs) extends SingleFileImporter {

  var fileTypes: String = ""
  override val csvFile: File = {
    if(file.contains("=")){
      fileTypes = file.split("=")(0)
      new File(file.split("=")(1))
    }else{
      new File(file)
    }
  }
  override val cmd: ImportCmd = importCmd
  override val importerFileReader: ImporterFileReader = new ImporterFileReader(csvFile, importCmd.delimeter)
  override val headLine: Array[String] = importerFileReader.getHead.getAsArray
  override val idIndex: Int = {
    val columnId: Int = headLine.indexWhere(item => item.contains("REL_ID"))
//    if (columnId == -1) throw new Exception("No :REL_ID column.")
    columnId
  }
  override val labelIndex: Int = {
    val columnId: Int = headLine.indexWhere(item => item.contains(":TYPE"))
//    if (columnId == -1) throw new Exception("No :TYPE column.")
    columnId
  }
  override val estLineCount: Long = estLineCount(csvFile)
  override val taskCount: Int = globalArgs.coreNum / 4

  val fromIdIndex: Int = headLine.indexWhere(item => item.contains(":START_ID"))
  var fromLabel: String = ""
  if(headLine(fromIdIndex).contains("(")){
    fromLabel = headLine(fromIdIndex).split("\\(")(1).replace(")","")
  }
  val toIdIndex: Int = headLine.indexWhere(item => item.contains(":END_ID"))
  var toLabel:String = ""
  if(headLine(toIdIndex).contains("(")){
    toLabel = headLine(toIdIndex).split("\\(")(1).replace(")","")
  }
  override val propHeadMap: Map[Int, (Int, String)] = {
    headLine.zipWithIndex.map(item => {
      if (item._2 == idIndex || item._2 == labelIndex || item._2 == fromIdIndex || item._2 == toIdIndex) {
        if (item._1.split(":")(0).length == 0 || item._1.split(":")(0) == "REL_ID") {
          (-1, (-1, ""))
        } else {
          val pair = item._1.split(":")
          if (pair(0) == "") throw new Exception(s"Missed property name in column ${item._2}.")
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

  val relationDB = globalArgs.relationDB
  val inRelationDB = globalArgs.inRelationDB
  val outRelationDB = globalArgs.outRelationDB
  val relationTypeDB = globalArgs.relationTypeDB

  val writeOptions: WriteOptions = new WriteOptions()
  writeOptions.setDisableWAL(true)
  writeOptions.setIgnoreMissingColumnFamilies(true)
  writeOptions.setSync(false)

  val innerFileRelCountByType: ConcurrentHashMap[Int, Long] = new ConcurrentHashMap[Int, Long]()
  val estEdgeCount: Long = estLineCount
  lazy private val blobStore = new BlobStoreAPI(globalArgs.unstructuredDB, globalArgs.arrayBlobDB)

  override protected def _importTask(taskId: Int): Boolean = {
    val innerTaskRelCountByType: mutable.HashMap[Int, Long] = new mutable.HashMap[Int, Long]()
    val serializer = RelationshipSerializer

    val inBatch = new WriteBatch()
    val outBatch = new WriteBatch()
    val storeBatch = new WriteBatch()
    val labelBatch = new WriteBatch()

    while (importerFileReader.notFinished) {
      val batchData = importerFileReader.getLines
      if (batchData.nonEmpty) {
        batchData.foreach(line => try{
          val lineArr = line.getAsArray
          val relation = _wrapEdge(lineArr)
          val sblobs = new mutable.HashMap[Int, Array[Blob]]()
          val blobs = new mutable.HashMap[PropertyId, Array[BlobWithId]]()
          val propsWithBlobId: Map[Int, Any]  = relation._5.map {
            case (propId, propValue) =>
              propValue match {
                case blobImpl: Blob => {
                  val blobId = BlobIdGenerator.generateBlobId(blobImpl)
                  val blobWithId: BlobWithId = BlobWithId(blobId, blobImpl)
                  blobs.put(propId, Array(blobWithId))
                  (propId, blobWithId)
                }
                case blobImplArr: Array[Blob] => {
                  val blobWithIds: Array[BlobWithId] = blobImplArr.map(item => BlobWithId(BlobIdGenerator.generateBlobId(item), item))
                  blobs.put(propId, blobWithIds)
                  (propId, blobWithIds)
                }
                case sblob: Sblob => {
                  sblobs.put(propId, sblob.blobs)
                  (propId, SBlobPointer)
                }
                case _ =>(propId, propValue)
              }
          }
          if (blobs.nonEmpty) {
            blobStore.putBlobs(relation._1, blobs.flatMap(_._2))
          }
          if (sblobs.nonEmpty) {
            blobStore.putSblobs(relation._1, generateSBlobStream((relation._1, sblobs.toMap)))
          }
          val serializedRel = serializer.encodeRelationship(relation._1, relation._2, relation._3, relation._4, propsWithBlobId)
          _countMapAdd(innerTaskRelCountByType, relation._4, 1L)
          storeBatch.put(RelationshipSerializer.encodeRelationshipKey(relation._1), serializedRel)
          inBatch.put(RelationshipSerializer.encodeDirectedRelationshipKey(relation._3, relation._4, relation._2), BaseSerializer.encodeLong(relation._1))
          outBatch.put(RelationshipSerializer.encodeDirectedRelationshipKey(relation._2, relation._4, relation._3), BaseSerializer.encodeLong(relation._1))
          labelBatch.put(RelationshipSerializer.encodeRelationshipTypeKey(relation._4, relation._1), Array.emptyByteArray)

        }
        catch {
          case e:Exception => logger.info(line.getAsString)
            logger.info(e.getMessage)
        }
        )
        val f1: Future[Unit] = Future {
          relationDB.write(writeOptions, storeBatch)
        }
        val f2: Future[Unit] = Future {
          inRelationDB.write(writeOptions, inBatch)
        }
        val f3: Future[Unit] = Future {
          outRelationDB.write(writeOptions, outBatch)
        }
        val f4: Future[Unit] = Future {
          relationTypeDB.write(writeOptions, labelBatch)
        }
        Await.result(f1, Duration.Inf)
        Await.result(f2, Duration.Inf)
        Await.result(f3, Duration.Inf)
        Await.result(f4, Duration.Inf)

        storeBatch.clear()
        inBatch.clear()
        outBatch.clear()
        labelBatch.clear()
//        globalArgs.importerStatics.relCountAddBy(batchData.length)
        globalArgs.importerStatics.relPropCountAddBy(batchData.length * propHeadMap.size)
        propHeadMap.foreach(kv=>globalArgs.importerStatics.relPropCountByNameAdd(kv._2._1, batchData.length))
      }
    }

    innerTaskRelCountByType.foreach(kv => _countMapAdd(innerFileRelCountByType, kv._1, kv._2))
    val f1: Future[Unit] = Future {
      relationDB.flush()
    }
    val f2: Future[Unit] = Future {
      inRelationDB.flush()
    }
    val f3: Future[Unit] = Future {
      outRelationDB.flush()
    }
    val f4: Future[Unit] = Future {
      relationTypeDB.flush()
    }
    Await.result(f1, Duration.Inf)
    Await.result(f2, Duration.Inf)
    Await.result(f3, Duration.Inf)
    Await.result(f4, Duration.Inf)
    true
  }

  private def _wrapEdge(lineArr: Array[String]) = {
    val relId: Long = globalArgs.importerStatics.relCountAddBy(1L)
    val fromLabelId: Long = lineArr(fromIdIndex).replace("\"","").toLong
    val toLabelId: Long = lineArr(toIdIndex).replace("\"","").toLong

    val fromId: Long = decodeLong(globalArgs.nodeIdMapStore.get(PDBMetaData.getLabelId(fromLabel), fromLabelId))
    val toId: Long = decodeLong(globalArgs.nodeIdMapStore.get(PDBMetaData.getLabelId(toLabel), toLabelId))

    val edgeType: Int = {
      if(labelIndex == -1){
        PDBMetaData.getTypeId(fileTypes)
      }else{
        PDBMetaData.getTypeId(lineArr(labelIndex))
      }
    }
    val propMap: Map[Int, Any] = _getPropMap(lineArr, propHeadMap)

    (relId, fromId, toId, edgeType, propMap)
  }

  import io.netty.buffer.{ByteBuf, PooledByteBufAllocator}
  val allocator: PooledByteBufAllocator = PooledByteBufAllocator.DEFAULT
  def decodeLong(bytes: Array[Byte], readIndex: Int = 0): Long = {
    val _bytebuf = allocator.directBuffer()
    _bytebuf.writeBytes(bytes)
    _bytebuf.readerIndex(readIndex)
    val long = _bytebuf.readLong()
    _bytebuf.release()
    long
  }
  override protected def _commitInnerFileStatToGlobal(): Boolean = {
    innerFileRelCountByType.foreach(kv => globalArgs.importerStatics.relTypeCountAdd(kv._1, kv._2))
    true
  }

}
