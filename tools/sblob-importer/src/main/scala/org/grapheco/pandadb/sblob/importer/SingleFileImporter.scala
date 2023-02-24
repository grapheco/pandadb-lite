package org.grapheco.pandadb.sblob.importer

import com.typesafe.scalalogging.LazyLogging
import io.netty.buffer.PooledByteBufAllocator
import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.blob.SBlobPointer
import org.grapheco.pandadb.importer.{CSVIOTools, ImportCmd, ImporterFileReader}
import org.grapheco.pandadb.serializer.SBlobMetaDataSerializer

import java.io.{ByteArrayInputStream, File, InputStream}
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.mutable
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration.Duration
import scala.concurrent.{Await, Future}

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 9:35 2021/1/15
 * @Modified By:
 */
trait SingleFileImporter extends LazyLogging {
  val csvFile: File
  val idIndex: Int
  val labelIndex: Int
  val importerFileReader: ImporterFileReader
  val headLine: Array[String]
  val estLineCount: Long
  val taskCount: Int
  val cmd: SBlobImportCmd

  // [index, (propName, propTypeId)]
  val propHeadMap: Map[Int, (String, String)]

  protected def _importTask(taskId: Int): Boolean

  //get all sblob props
  protected def _getPropMap(lineArr: Array[String], propHeadMap: Map[Int, (String, String)]): Map[String, Array[Blob]] = {
    //propMap:Map[propName,propValue]
    var propMap: Map[String, Array[Blob]] = Map[String, Array[Blob]]()
    propHeadMap.foreach(kv => {
      val index = kv._1
      val propName = kv._2._1
      val   propValue: Any = try {
        kv._2._2 match {
          case "blob[]insblob"=> lineArr(index).trim.replace("[", "")
            .replace("]", "")
            .split(cmd.arrayDelimeter)
            .map{item =>
              val blobAddress = item.trim
              val p = "(?i)(http|https|file|ftp|ftps):\\/\\/[\\w\\-_]+(\\.[\\w\\-_]+)+([\\w\\-\\.,@?^=%&:/~\\+#]*[\\w\\-\\@?^=%&/~\\+#])?".r
              if (p.findFirstIn(blobAddress).isDefined) Blob.fromURL(blobAddress)
              else Blob.fromFile(new File(blobAddress))
            }
          case _ => ""
        }
      } catch {
        case ex: Exception => throw new Exception(s"Bad content at ${lineArr.mkString(",")} in ${csvFile.getAbsoluteFile}, error occurs at column $index.")
      }
      propValue match {
        case blobs: Array[Blob] => propMap += (propName -> blobs)
        case _ =>
      }
    })
    propMap
  }

  def estLineCount(file: File): Long = {
    CSVIOTools.estLineCount(file)
  }

  def importData(): Unit = {
    val taskId: AtomicInteger = new AtomicInteger(0)
    val taskArray: Array[Future[Boolean]] = new Array[Int](taskCount).map(item => Future {
      _importTask(taskId.getAndIncrement())
    })
    taskArray.foreach(task => {
      Await.result(task, Duration.Inf)
    })
  }

  def generateSBlobStream(node: (Long, Map[String, Array[Blob]])): InputStream = {
    val allocator: PooledByteBufAllocator = PooledByteBufAllocator.DEFAULT
    val _bytebuf = allocator.directBuffer()
    var offset: Long = 0L
    val metaData: mutable.Map[String, (Long, Int)] = mutable.Map[String, (Long, Int)]()
    node._2.toList.foreach(prop => {
      prop._2.zipWithIndex.foreach(item => {
        val blob = item._1
        metaData.put(s"${prop._1}-${item._2}",(offset, blob.length.toInt))
        offset = offset + blob.length
        _bytebuf.writeBytes(blob.toBytes())
      })
    })
    val serializer = SBlobMetaDataSerializer
    val metadataBytes = serializer.encodeSBLOBMetaData(metaData.toMap)
    val contentBytes = serializer.releaseBuf(_bytebuf)
    new ByteArrayInputStream(metadataBytes ++ contentBytes)
  }
}
