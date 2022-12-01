package org.grapheco.pandadb.blob

import org.apache.commons.codec.binary.Hex
import org.grapheco.lynx.cypherplus.StreamUtils
import org.grapheco.lynx.cypherplus.blob.BlobId

import java.io.{ByteArrayInputStream, DataInputStream, InputStream}

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 17:29 2022/12/1
 * @Modified By:
 */
case class BlobId(id1: Long) {

  def asByteArray(): Array[Byte] = {
    StreamUtils.convertLong2ByteArray(id1);
  }

  def asLiteralString(): String = {
    Hex.encodeHexString(asByteArray());
  }

  override def equals(obj: Any): Boolean = obj match {
    case BlobId(id2) => id1 == id2
    case _ => false
  }
}

object BlobId {
  val EMPTY = new BlobId(0)

  def fromBytes(bytes: Array[Byte]): BlobId = {
    val is = new DataInputStream(new ByteArrayInputStream(bytes))
    new BlobId(is.readLong());
  }

  def readFromStream(is: InputStream): BlobId = {
    val bytes = new Array[Byte](16)
    new DataInputStream(is).readFully(bytes)
    fromBytes(bytes)
  }

  def fromPlainId(plainId: Long): BlobId = {
    new BlobId(plainId)
  }
}
