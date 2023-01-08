package org.grapheco.pandadb.blob

import org.grapheco.lynx.cypherplus.Blob

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 17:18 2022/12/1
 * @Modified By:
 */
trait BlobValueManager {
  def putBlob(blobId: BlobId, blob: Blob): Boolean

  def putBlob(bigBlob: BigBlob):Boolean

  def putBlobs(iterator: Iterator[(BlobId, Blob)]): Boolean

  def getBlob(blobId: BlobId): Blob

  def getBlobs(iterator: Iterator[BlobId]):Iterator[Blob]

  def rmBlob(blobId: BlobId): Boolean

  def rmBlobs(iterator: Iterator[BlobId]):Boolean
}
