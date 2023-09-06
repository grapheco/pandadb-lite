package org.grapheco.pandadb.importer

import io.netty.buffer.PooledByteBufAllocator
import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.blob.Sblob
import org.grapheco.pandadb.importer.{CSVIOTools, ImporterFileReader, ImportCmd}
import org.grapheco.pandadb.serializer.SBlobMetaDataSerializer
import org.grapheco.pandadb.util.Logging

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
trait SingleFileImporter extends Logging{
  val csvFile: File
  val idIndex: Int
  val labelIndex: Int
  val importerFileReader: ImporterFileReader
  val headLine: Array[String]
  val estLineCount: Long
  val taskCount: Int
  val cmd: ImportCmd

  // [index, (propId, propTypeId)]
  val propHeadMap: Map[Int, (Int, String)]

  protected def _importTask(taskId: Int): Boolean

  protected def _getPropMap(lineArr: Array[String], propHeadMap: Map[Int, (Int, String)]): Map[Int, Any] = {
    var propMap: Map[Int, Any] = Map[Int, Any]()
    propHeadMap.foreach(kv => {
      val index = kv._1
      val propId = kv._2._1
      val propValue: Any = try {
        kv._2._2 match {
          case "long" => lineArr(index).toLong
          case "int" => lineArr(index).toInt
          case "boolean" => lineArr(index).toBoolean
          case "double" => lineArr(index).toDouble
          case "string" => lineArr(index).replace("\"", "")
          case "blob" =>
            val blobAddress = lineArr(index).trim
            if(blobAddress=="\"\"" || blobAddress==""){
              Blob.makeBlob(0,null,null)
            }else{
              val p = "(?i)(http|https|file|ftp|ftps):\\/\\/[\\w\\-_]+(\\.[\\w\\-_]+)+([\\w\\-\\.,@?^=%&:/~\\+#]*[\\w\\-\\@?^=%&/~\\+#])?".r
              if (p.findFirstIn(blobAddress).isDefined) Blob.fromURL(blobAddress)
              else Blob.fromFile(new File(blobAddress))
            }
          case "sblob" => Sblob(lineArr(index).trim.replace("[", "")
            .replace("]", "")
            .split(cmd.arrayDelimeter)
            .map { item =>
              val blobAddress = item.trim
              val p = "(?i)(http|https|file|ftp|ftps):\\/\\/[\\w\\-_]+(\\.[\\w\\-_]+)+([\\w\\-\\.,@?^=%&:/~\\+#]*[\\w\\-\\@?^=%&/~\\+#])?".r
              if (p.findFirstIn(blobAddress).isDefined) Blob.fromURL(blobAddress)
              else Blob.fromFile(new File(blobAddress))
            })
          case "blob[]"=> lineArr(index).trim.replace("[", "")
            .replace("]", "")
            .split(cmd.arrayDelimeter)
            .map{item =>
              val blobAddress = item.trim
              val p = "(?i)(http|https|file|ftp|ftps):\\/\\/[\\w\\-_]+(\\.[\\w\\-_]+)+([\\w\\-\\.,@?^=%&:/~\\+#]*[\\w\\-\\@?^=%&/~\\+#])?".r
              if (p.findFirstIn(blobAddress).isDefined) Blob.fromURL(blobAddress)
              else Blob.fromFile(new File(blobAddress))
            }
          case "long[]" => lineArr(index).trim.replace("[", "")
            .replace("]", "")
            .split(cmd.arrayDelimeter)
            .map(item => item.trim.toLong).toArray[Any]
          case "int[]" => lineArr(index).trim.replace("[", "")
            .replace("]", "")
            .split(cmd.arrayDelimeter)
            .map(item => item.trim.toInt)
            .toArray[Any]
          case "string[]" => lineArr(index).replace("[", "")
            .replace("]", "")
            .split(cmd.arrayDelimeter)
            .map(f => f.trim)
            .toArray[Any]
          case "boolean[]" => lineArr(index).trim.replace("[", "")
            .replace("]", "")
            .split(cmd.arrayDelimeter)
            .map(item => item.trim.toBoolean)
            .toArray[Any]
          case "double[]" => lineArr(index).trim.replace("[", "")
            .replace("]", "")
            .split(cmd.arrayDelimeter)
            .map(item => item.trim.toDouble)
            .toArray[Any]
          case _ => lineArr(index).replace("\"", "")
        }
      } catch {
        case ex: Exception => throw new Exception(s"Bad content at ${lineArr.mkString(",")} in ${csvFile.getAbsoluteFile}, error occurs at column $index.")
      }
      propMap += (propId -> propValue)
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
    _commitInnerFileStatToGlobal()
  }

  protected def _countMapAdd(countMap: mutable.Map[Int, Long], key: Int, addBy: Long): Long = {
    this.synchronized {
      if (countMap.contains(key)) {
        val countBeforeAdd: Long = countMap.getOrElse(key, 0.toLong)
        val countAfterAdd: Long = countBeforeAdd + addBy
        countMap.put(key, countAfterAdd)
        countAfterAdd
      } else {
        countMap.put(key, addBy)
        addBy
      }
    }
  }

  protected def _commitInnerFileStatToGlobal(): Boolean

  def generateSBlobStream(node: (Long, Map[Int, Array[Blob]])): InputStream = {
    val allocator: PooledByteBufAllocator = PooledByteBufAllocator.DEFAULT
    val _bytebuf = allocator.directBuffer()
    var offset: Long = 0L
    val metaData: mutable.Map[String, (Long, Int)] = mutable.Map[String, (Long, Int)]()
    node._2.toList.foreach(prop => {
      prop._2.zipWithIndex.foreach(item => {
        val blob = item._1
        metaData.put(s"${prop._1}-${item._2}", (offset, blob.length.toInt))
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
