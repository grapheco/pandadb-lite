package org.grapheco.pandadb.sblob.importer

import scala.util.Random

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 20:49 2023/1/13
 * @Modified By:
 */
class SBLOBGenerator {
//  Iterator(prop[i]-[j],4*1024)
  def generateSBlob(innerBlobNameAndLength: Iterator[(String, Int)]): Array[Byte] = {
    var offset: Long = 0L
    val nameAndLengthAndOffset: Iterator[(String, Int, Long)] = innerBlobNameAndLength.map{
      case (name, length) => {
        val result = (name, length, offset)
        offset += length
        result
      }
    }

    val blobContent: Array[Byte] = innerBlobNameAndLength.map{
      case (name, length) => new Array[Byte](length).map(_ => Random.nextInt().toByte)
    }.toArray.flatten

    Array.emptyByteArray
  }

}
