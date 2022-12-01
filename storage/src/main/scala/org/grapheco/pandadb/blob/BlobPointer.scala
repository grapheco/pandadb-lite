package org.grapheco.pandadb.blob

import org.grapheco.lynx.cypherplus.{BlobWithId, MimeType}
import org.grapheco.lynx.cypherplus.blob.BlobId
import org.grapheco.pandadb.serializer.BlobSerializer

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 17:27 2022/12/1
 * @Modified By:
 */
object BlobPointerFactory {
  def fromBlob(blob: BlobWithId) : BlobPointer = {
    BlobPointer(blob.id, blob.mimeType, blob.length.toInt)
  }
}

case class BlobPointer(id: BlobId, mimeType: MimeType, length: Int) {

  def this(blob: BlobWithId) {
    this(blob.id, blob.mimeType, blob.length.toInt)
  }

  def getIDBytes(): Array[Byte] = id.asByteArray()
  def getBytes(): Array[Byte] = BlobSerializer.encodeBlobPointer(this)

//  def getBlob: BlobWithId = blobContentStore.get(this)

  override def equals(obj: Any): Boolean = obj match {
    case pointer: BlobPointer => {
      id.id1 == pointer.id.id1 &&
        mimeType.code == pointer.mimeType.code &&
        mimeType.text == pointer.mimeType.text &&
        length == pointer.length
    }
    case _ => false
  }
}
