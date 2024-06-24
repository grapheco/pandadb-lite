package org.grapheco.pandadb.importer

import org.grapheco.pandadb.serializer.{SBlobMetaDataSerializer, SerializerExtendedDataType}
import org.grapheco.pandadb.util.{Logging, PluginUtil}

import java.io.{ByteArrayInputStream, File, InputStream}
import java.time.LocalDate
import java.util.concurrent.atomic.AtomicInteger
import java.time.format.DateTimeFormatter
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
    val classNames: Seq[String] = PluginUtil.getClassNamesByInterface("org.grapheco.lynx.cypherplus.BlobExpand")
    val p = "(?i)(http|https|file|ftp|ftps):\\/\\/[\\w\\-_]+(\\.[\\w\\-_]+)+([\\w\\-\\.,@?^=%&:/~\\+#]*[\\w\\-\\@?^=%&/~\\+#])?".r
    propHeadMap.foreach(kv => {
      val index = kv._1
      val propId = kv._2._1
      val propValue: Any =  {
        kv._2._2 match {
          case "long" => lineArr(index).replace("\"","").toLong
          case "int" => lineArr(index).replace("\"","").toInt
          case "boolean" => lineArr(index).replace("\"","").toBoolean
          case "double" => lineArr(index).replace("\"","").toDouble
          case "string" => lineArr(index).replace("\"", "")
          case "date" => {
            val dateStr = lineArr(index).replace("\"", "")
            val formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd")
            LocalDate.parse(dateStr, formatter)
          }
          case "long[]" => lineArr(index).replace("\"","").trim.replace("[", "")
            .replace("]", "")
            .split(cmd.arrayDelimeter)
            .map(item => item.trim.toLong).toArray[Any]
          case "int[]" => lineArr(index).replace("\"","").trim.replace("[", "")
            .replace("]", "")
            .split(cmd.arrayDelimeter)
            .map(item => item.trim.toInt)
            .toArray[Any]
          case "string[]" => lineArr(index).replace("\"","").replace("[", "")
            .replace("]", "")
            .split(cmd.arrayDelimeter)
            .map(f => f.trim)
            .toArray[Any]
          case "boolean[]" => lineArr(index).replace("\"","").trim.replace("[", "")
            .replace("]", "")
            .split(cmd.arrayDelimeter)
            .map(item => item.trim.toBoolean)
            .toArray[Any]
          case "double[]" => lineArr(index).replace("\"","").trim.replace("[", "")
            .replace("]", "")
            .split(cmd.arrayDelimeter)
            .map(item => item.trim.toDouble)
            .toArray[Any]
          case item if item.endsWith("[]")=> {
            val typeFactory = SerializerExtendedDataType.getExtendedDataTypeObject(item.trim.replace("[", "").replace("]", ""))
              .getOrElse(throw new Exception(s"No defined $item data type"))
            lineArr(index).replace("\"", "").trim.replace("[", "").replace("]", "").split(cmd.arrayDelimeter)
              .map { address =>
                val blobAddress = address.trim
                if (blobAddress == "") null else typeFactory.fromString(blobAddress)
              }
          }
          case item => {
            val blobAddress = lineArr(index).replace("\"", "").trim
            val typeFactory = SerializerExtendedDataType.getExtendedDataTypeObject(item)
              .getOrElse(throw new Exception(s"No defined $item data type"))
            if (blobAddress == "") null else {
              val result = typeFactory.fromString(blobAddress)
              result
            }
          }
        }
      }
//      catch {
//        case ex: Exception => throw new Exception(s"Bad content at ${lineArr.mkString(",")} in ${csvFile.getAbsoluteFile}, error occurs at column $index.")
//      }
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
}
