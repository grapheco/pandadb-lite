package org.grapheco.pandadb

import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.blob.BlobId
import org.grapheco.pandadb.store.meta.TypeManager.{NodeId, PropertyId}

import java.io.File

case class NodeGenerator() {
  val pandaInstanceContext = PandaInstanceContext

  def generateNode(file:File): (NodeId, Array[(PropertyId, Array[(BlobId, Blob)])]) = {
    val blobs = Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
      .map(x => (x, Array((BlobId(pandaInstanceContext.blobIdGenerator.nextId.toString), Blob.fromFile(file))
        ,(BlobId(pandaInstanceContext.blobIdGenerator.nextId.toString), Blob.fromFile(file))
        ,(BlobId(pandaInstanceContext.blobIdGenerator.nextId.toString), Blob.fromFile(file))
        ,(BlobId(pandaInstanceContext.blobIdGenerator.nextId.toString), Blob.fromFile(file))
        ,(BlobId(pandaInstanceContext.blobIdGenerator.nextId.toString), Blob.fromFile(file))
        ,(BlobId(pandaInstanceContext.blobIdGenerator.nextId.toString), Blob.fromFile(file))
        ,(BlobId(pandaInstanceContext.blobIdGenerator.nextId.toString), Blob.fromFile(file))
        ,(BlobId(pandaInstanceContext.blobIdGenerator.nextId.toString), Blob.fromFile(file))
        ,(BlobId(pandaInstanceContext.blobIdGenerator.nextId.toString), Blob.fromFile(file))
        ,(BlobId(pandaInstanceContext.blobIdGenerator.nextId.toString), Blob.fromFile(file)))))
    (pandaInstanceContext.blobIdGenerator.nextId, blobs)
  }

  def generateNodeNew(file:File):(NodeId,Array[(PropertyId,Array[Blob])]) = {
    val blobs = Array(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
      .map(x => (x, Array(Blob.fromFile(file)
        , Blob.fromFile(file)
        , Blob.fromFile(file)
        , Blob.fromFile(file)
        , Blob.fromFile(file)
        , Blob.fromFile(file)
        , Blob.fromFile(file)
        , Blob.fromFile(file)
        , Blob.fromFile(file)
        , Blob.fromFile(file)
      )))
    (pandaInstanceContext.blobIdGenerator.nextId, blobs)
  }
}
