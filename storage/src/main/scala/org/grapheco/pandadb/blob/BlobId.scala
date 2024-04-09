package org.grapheco.pandadb.blob

import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.lynx.cypherplus.blob.BlobId
import org.grapheco.pandadb.PandaInstanceContext

/**
 * @author ：tianyao
 * @date ：Created in 2022/12/1510:44 AM
 * @description：${description }
 * @modified By：
 * @version: $version$
 */

object BlobIdGenerator {

  def generateBlobId(blob: Blob): BlobId = {
    //    val sha256: MessageDigest = MessageDigest.getInstance("SHA-256")
    //    sha256.update(blob.toBytes())
    //    BlobId(BaseEncoding.base16.encode(sha256.digest).toLowerCase(Locale.US))
    BlobId(PandaInstanceContext.blobIdGenerator.nextId)
  }
}

case class BlobWithId(blobId:BlobId,blob: Blob)

case class Sblob(blobs:Array[Blob])

trait BlobPointer {
}

case class SBlobPointer() {
}