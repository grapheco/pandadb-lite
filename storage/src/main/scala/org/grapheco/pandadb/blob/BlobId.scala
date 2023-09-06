package org.grapheco.pandadb.blob

import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.store.meta.TypeManager.{NodeId, PropertyId}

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
    BlobId(PandaInstanceContext.blobIdGenerator.nextId.toString)
  }
}

//actually a string value
case class BlobId(id1: String)
//  extends BlobPointer

case class BlobWithId(blobId:BlobId,blob: Blob)

case class Sblob(blobs:Array[Blob])

trait BlobPointer {
    def getBlobs(nodeOrRelationId: NodeId, blobIds: Iterator[BlobId]): Iterator[Blob] =
      MinioCoordinateBlobClient.getBlobs(nodeOrRelationId,blobIds)
    def getBlob(nodeOrRelationId:NodeId,blobId: BlobId):Blob =
      MinioCoordinateBlobClient.getBlob(nodeOrRelationId,blobId)
}

case class SBlobPointer() {
  def getBlob(nodeOrRelationId: NodeId, propertyName: String): Iterator[Blob] =
    MinioCoordinateBlobClient.getBlob(nodeOrRelationId, propertyName)

  def getBlob(nodeOrRelationId: NodeId, propertyNameId: Int): Iterator[Blob] =
    MinioCoordinateBlobClient.getBlob(nodeOrRelationId, propertyNameId.toString)

}