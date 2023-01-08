package org.grapheco.pandadb.blob

import org.elasticsearch.action.ActionListener
import org.elasticsearch.action.bulk.{BulkRequest, BulkResponse}
import org.elasticsearch.action.delete.{DeleteRequest, DeleteResponse}
import org.elasticsearch.action.get.{GetRequest, GetResponse, MultiGetRequest}
import org.elasticsearch.action.index.IndexRequest
import org.elasticsearch.action.update.{UpdateRequest, UpdateResponse}
import org.elasticsearch.client.RequestOptions
import org.grapheco.pandadb.store.index.ESClientAPI
import org.grapheco.pandadb.store.meta.TypeManager.{NodeId, PropertyId}

import java.util
import scala.collection.JavaConverters.mapAsScalaMapConverter


class BlobESClientAPI(ESHostName: String, port: Int) extends ESClientAPI(ESHostName, port) {

  def serializeId(nodeOrRelationId: NodeId, propertyKeyId: PropertyId): String = {
    "%019d".format(nodeOrRelationId)+"%010d".format(propertyKeyId)
  }

  def deserializeId(id: String): Long = {
    id.substring(0, 19).toLong
  }

  def getBlobIds(nodeOrRelationId: NodeId, propertyKeyId: PropertyId, indexName: String = "blobPointer"): Array[BlobId] = {
    val getRequest: GetRequest = new GetRequest(
      indexName.toLowerCase(),
      serializeId(nodeOrRelationId, propertyKeyId))
    val response: GetResponse = client.get(getRequest, RequestOptions.DEFAULT)
    response.getSource.get("blobId").asInstanceOf[String].split(",").map(BlobId)
  }

  def getBlobIdsByIds(iterator: Iterator[(NodeId, PropertyId)], indexName: String = "blobPointer"): Iterator[(String, Array[BlobId])] = {
    val request = new MultiGetRequest()
    iterator.foreach(v => request.add(new MultiGetRequest.Item(indexName.toLowerCase(), serializeId(v._1, v._2))))
    val responses = client.mget(request, RequestOptions.DEFAULT)
    val blobMap = new util.HashMap[String, Array[BlobId]]()
    responses.getResponses.foreach(response => {
      val getResponse = response.getResponse
      val docId = getResponse.getId
      val blobs = getResponse.getSource.get("blobId").asInstanceOf[String].split(",").map(BlobId)
      if (blobMap.get(docId).isEmpty) blobMap.put(docId, blobs)
      else blobMap.put(docId, blobMap.get(docId) ++ blobs)
    })
    blobMap.asScala.iterator
  }

  def saveBlobIds(nodeOrRelationId: NodeId, propertyKeyId: PropertyId, source: Array[BlobId], indexName: String = "blobPointer"): Unit = {
    val _id = serializeId(nodeOrRelationId, propertyKeyId)
    val jsonMap = new java.util.HashMap[String, Object]()
    jsonMap.put("blobId", source.map(_.id1).mkString(","))
    val indexRequest = new IndexRequest().index(indexName.toLowerCase()).id(_id).source(jsonMap)
    val updateRequest = new UpdateRequest().index(indexName.toLowerCase()).id(_id)
      .doc(jsonMap).upsert(indexRequest)
    client.update(updateRequest, RequestOptions.DEFAULT)
  }

  def saveBlobIdsWithIds(nodeOrRelationId: NodeId, value: Array[(PropertyId, Array[BlobId])], indexName: String = "blobPointer"): Unit = {
    val contents = value.map(kvs => {
      val id = serializeId(nodeOrRelationId, kvs._1)
      val jsonMap = new util.HashMap[String, Object]()
      jsonMap.put("blobId", kvs._2.map(_.id1).mkString(","))
      (id, jsonMap)
    })
    val request: BulkRequest = new BulkRequest()
    contents.foreach(content => {
      val indexRequest = new IndexRequest().index(indexName.toLowerCase()).id(content._1).source(content._2)
      val updateRequest = new UpdateRequest().index(indexName.toLowerCase()).id(content._1)
        .doc(content._2).upsert(indexRequest)
      request.add(updateRequest)
    })
    client.bulk(request, RequestOptions.DEFAULT)
  }

  def saveNodeBlobInfo(bigBlob: BigBlob, indexName: String = "blobPointer"): Unit = {
    val offsetInfo = bigBlob.getOffset()
    val nodeOrRelationId = offsetInfo._1
    val contents = offsetInfo._2.map(kvs => {
      val id = serializeId(nodeOrRelationId, kvs._1)
      val jsonMap = new util.HashMap[String, Object]()
      jsonMap.put("blobId", bigBlob.blobId)
      jsonMap.put("offset",kvs._2)
      (id, jsonMap)
    })
    val request: BulkRequest = new BulkRequest()
    contents.foreach(content => {
      val indexRequest = new IndexRequest().index(indexName.toLowerCase()).id(content._1).source(content._2)
      val updateRequest = new UpdateRequest().index(indexName.toLowerCase()).id(content._1)
        .doc(content._2).upsert(indexRequest)
      request.add(updateRequest)
    })
    try {
      client.bulk(request, RequestOptions.DEFAULT)
    } catch {
      case exception: Exception => request.requests().forEach(re=>re.id())
    }
  }

  def deleteBlobIds(nodeOrRelationId: NodeId, propertyKeyId: PropertyId, indexName: String = "blobPointer"): Unit = {
    val deleteRequest = new DeleteRequest().index(indexName.toLowerCase()).id(serializeId(nodeOrRelationId, propertyKeyId))
    val listener = new ActionListener[DeleteResponse]() {
      override def onResponse(deleteResponse: DeleteResponse): Unit = {
      }

      override def onFailure(e: Exception): Unit = {
      }
    }
    client.deleteAsync(deleteRequest, RequestOptions.DEFAULT, listener)
  }

  def deleteBlobIdsWithIds(iterator: Iterator[(NodeId, PropertyId)], indexName: String = "blobPointer"): Unit = {
    val request = new BulkRequest()
    iterator.foreach(v => request.add(new DeleteRequest(indexName.toLowerCase(), serializeId(v._1, v._2))))
    val listener = new ActionListener[BulkResponse]() {
      override def onResponse(bulkResponse: BulkResponse): Unit = {
      }

      override def onFailure(e: Exception): Unit = {
      }
    }
    client.bulkAsync(request, RequestOptions.DEFAULT, listener)
  }

}