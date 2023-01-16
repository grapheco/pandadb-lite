package org.grapheco.pandadb.sblob.importer

import org.grapheco.pandadb.serializer.SBlobMetaDataSerializer

import java.io.ByteArrayInputStream
import scala.util.Random

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 20:49 2023/1/13
 * @Modified By:
 */
class SBLOBGenerator {

  def initSBlob(innerBlobNum: Int, innerBlobSize: Int): ByteArrayInputStream = {

    val innerBlobNameAndLength: Iterator[(String, Int)] = new Array[Int](innerBlobNum).zipWithIndex.map {
      case (item, index) => {
        (s"prop${index / 10}-${index % 10}", innerBlobSize)
      }
    }.toIterator
    new ByteArrayInputStream(generateSBlob(innerBlobNameAndLength))
  }

  //  Iterator(prop[i]-[j],4*1024)
  def generateSBlob(innerBlobNameAndLength: Iterator[(String, Int)]): Array[Byte] = {
    val innerBlobNameAndLengthList = innerBlobNameAndLength.toList
    var offset: Long = 0L
    val nameAndLengthAndOffset: Map[String, (Long, Int)] = innerBlobNameAndLengthList.map {
      case (name, length) => {
        val result = (name, (offset, length))
        offset += length
        result
      }
    }.toMap

    val blobContent: Array[Byte] = innerBlobNameAndLengthList.map {
      case (name, length) => {
        new Array[Byte](length).map(_ => Random.nextInt().toByte)}
    }.toArray.flatten
    val metadata = SBlobMetaDataSerializer.encodeSBLOBMetaData(nameAndLengthAndOffset)
    metadata ++ blobContent
  }

}
