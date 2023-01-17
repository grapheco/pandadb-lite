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

  //10w 1KB blob
  val blobPool1:Array[Array[Byte]] = new Array[Array[Byte]](100000).map(_=>new Array[Byte](1024).map(_ => Random.nextInt().toByte))
  //1000 10kb
  val blobPool2:Array[Array[Byte]] = new Array[Array[Byte]](1000).map(_=>new Array[Byte](10240).map(_ => Random.nextInt().toByte))
  //200 100kb
  val blobPool3:Array[Array[Byte]] = new Array[Array[Byte]](200).map(_=>new Array[Byte](102400).map(_ => Random.nextInt().toByte))
  //100 500kb
  val blobPool4:Array[Array[Byte]] = new Array[Array[Byte]](100).map(_=>new Array[Byte](1024*500).map(_ => Random.nextInt().toByte))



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
        length match {
          case 1024=> blobPool1(Random.nextInt(100000))
          case 10240=>blobPool2(Random.nextInt(1000))
          case 102400=>blobPool3(Random.nextInt(200))
          case 512000=>blobPool4(Random.nextInt(100))
          case _=>new Array[Byte](length).map(_ => Random.nextInt().toByte)
        }
      }
    }.toArray.flatten
    val metadata = SBlobMetaDataSerializer.encodeSBLOBMetaData(nameAndLengthAndOffset)
    metadata ++ blobContent
  }


}
