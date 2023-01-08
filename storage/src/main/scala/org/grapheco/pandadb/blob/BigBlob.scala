package org.grapheco.pandadb.blob

import com.carrotsearch.hppc.ByteArrayList
import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.store.meta.TypeManager.{NodeId, PropertyId}

import java.io.{ByteArrayInputStream, InputStream}
import scala.collection.mutable.ArrayBuffer

case class BigBlob(nodeOrRelationId:Long,blobsWithProperty:Array[(PropertyId, Array[Blob])]){

  val blobId:String = PandaInstanceContext.blobIdGenerator.nextId.toString
  val blobArray = {
    val blob = new ArrayBuffer[Blob]()
    blobsWithProperty.map(x=>x._2).foreach(blob.appendAll(_))
    blob.toArray
  }

  def getStream():InputStream = {
    val bigBytes = new ArrayBuffer[Byte]()
    blobArray.map(blob => blob.toBytes()).foreach(bigBytes.appendAll(_))
    new ByteArrayInputStream(bigBytes.toArray)
  }

  def getOffset():(NodeId,Array[(PropertyId,Array[String])]) = {
    var offset = 0L
    val value = blobsWithProperty.map(blob => {
      val propertyId = blob._1
      val value = blob._2.map(x => {
        val setOffset = offset
        offset += x.length
//        (setOffset, x.length)
        s"${setOffset}-${x.length}"
      })
      (propertyId, value)
    })
    (nodeOrRelationId,value)
  }
}
