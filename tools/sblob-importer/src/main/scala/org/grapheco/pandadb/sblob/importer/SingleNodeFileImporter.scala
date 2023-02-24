package org.grapheco.pandadb.sblob.importer

import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.importer.ImporterFileReader

import java.io.File

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 10:20 2021/1/15
 * @Modified By:
 */
class SingleNodeFileImporter(file: File, importCmd: SBlobImportCmd, coreNum: Int = Runtime.getRuntime().availableProcessors(), blobWriter: BlobWriter) extends SingleFileImporter {

  override val csvFile: File = file
  override val cmd: SBlobImportCmd = importCmd
  override val importerFileReader: ImporterFileReader = new ImporterFileReader(file, importCmd.delimeter)
  override val headLine: Array[String] = importerFileReader.getHead.getAsArray
  override val idIndex: Int = {
    val columnID = headLine.indexWhere(item => item.contains(":ID"))
    if (columnID == -1) throw new Exception(s"no `:ID` column specify in ${csvFile.getName} file")
    columnID
  }
  override val labelIndex: Int = headLine.indexWhere(item => item.contains(":LABEL"))
  override val estLineCount: Long = estLineCount(csvFile)
  override val taskCount: Int = coreNum / 4

  override val propHeadMap: Map[Int, (String, String)] = {
    headLine.zipWithIndex.map(item => {
      if (item._2 == idIndex || item._2 == labelIndex) {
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

  /**
   * save blob to oss,
   * @param taskId
   * @return
   */
  override protected def _importTask(taskId: Int): Boolean = {
    while (importerFileReader.notFinished) {
      val batchData = importerFileReader.getLines
      batchData.foreach(line => {
        val lineArr = line.getAsArray
        val node: (Long, Map[String, Array[Blob]]) = _wrapNode(lineArr)
        val nid:Long = node._1
        if (nid % importCmd.totalServerNum == importCmd.serverSeq) blobWriter.putBlob(nid.toString, generateSBlobStream(node))
      })
    }
    true
  }

  /**
   * wrap node to (nodeId,Map[propName,propValue])
   *
   * @param lineArr
   * @return
   */
  private def _wrapNode(lineArr: Array[String]): (Long, Map[String, Array[Blob]]) = {
    val id = lineArr(idIndex).toLong
    val propMap: Map[String, Array[Blob]] = _getPropMap(lineArr, propHeadMap)
    (id, propMap)
  }
}
