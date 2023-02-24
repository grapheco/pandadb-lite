package org.grapheco.pandadb.sblob.importer

import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.blob.MinioCoordinateBlobClient
import org.grapheco.pandadb.importer.{GlobalArgs, ImportCmd, ImporterFileReader, PDBMetaData}
import org.grapheco.pandadb.serializer.{BaseSerializer, RelationshipSerializer}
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
 * @Date: Created in 21:18 2021/1/15
 * @Modified By:
 */
class SingleRelationFileImporter(file: File, importCmd: SBlobImportCmd, coreNum: Int = Runtime.getRuntime().availableProcessors(),blobWriter: BlobWriter) extends SingleFileImporter {

  override val csvFile: File = file
  override val cmd: SBlobImportCmd = importCmd
  override val importerFileReader: ImporterFileReader = new ImporterFileReader(csvFile, importCmd.delimeter)
  override val headLine: Array[String] = importerFileReader.getHead.getAsArray
  override val idIndex: Int = {
    val columnId: Int = headLine.indexWhere(item => item.contains("REL_ID"))
    if (columnId == -1) throw new Exception("No :REL_ID column.")
    columnId
  }
  override val labelIndex: Int = {
    val columnId: Int = headLine.indexWhere(item => item.contains(":TYPE"))
    if (columnId == -1) throw new Exception("No :TYPE column.")
    columnId
  }
  override val estLineCount: Long = estLineCount(csvFile)
  override val taskCount: Int = coreNum / 4

  val fromIdIndex: Int = headLine.indexWhere(item => item.contains(":START_ID"))
  val toIdIndex: Int = headLine.indexWhere(item => item.contains(":END_ID"))

  override val propHeadMap: Map[Int, (String, String)] = {
    headLine.zipWithIndex.map(item => {
      if (item._2 == idIndex || item._2 == labelIndex || item._2 == fromIdIndex || item._2 == toIdIndex) {
        (-1, ("-1", ""))
      } else {
        val pair = item._1.split(":")
        val propName = pair(0)
        val propType = {
          if (pair.length == 2) pair(1).toLowerCase()
          else "string"
        }
        (item._2, (propName, propType))
      }
    }).toMap.filter(item => item._1 > -1)
  }

  //save blob to oss
  override protected def _importTask(taskId: Int): Boolean = {
    while (importerFileReader.notFinished) {
      val batchData = importerFileReader.getLines
      if (batchData.nonEmpty) {
        batchData.foreach(line => {
          val lineArr = line.getAsArray
          val relation: (Long, Map[String, Array[Blob]]) = _wrapEdge(lineArr)
          val rid:Long = relation._1
          if (rid % importCmd.totalServerNum == importCmd.serverSeq) blobWriter.putBlob(rid.toString, generateSBlobStream(relation))
        })
      }
    }
    true
  }

  private def _wrapEdge(lineArr: Array[String]) = {
    val relId: Long = lineArr(idIndex).toLong
    val propMap: Map[String, Array[Blob]] = _getPropMap(lineArr, propHeadMap)
    (relId, propMap)
  }

}
