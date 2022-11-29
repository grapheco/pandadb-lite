package org.grapheco.pandadb.store.index

import org.elasticsearch.action.ActionListener
import org.elasticsearch.action.bulk.{BulkRequest, BulkResponse}
import org.elasticsearch.action.get.GetRequest
import org.elasticsearch.action.index.IndexRequest
import org.elasticsearch.action.update.UpdateRequest
import org.elasticsearch.client.RequestOptions
import org.grapheco.pandadb.store.node.{NodeStoreSPI, StoredNodeWithProperty}
import org.grapheco.pandadb.store.relationship.{RelationStoreSPI, StoredRelationshipWithProperty}

import java.util
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.Future

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 13:28 2022/10/23
 * @Modified By:
 */
class ESPropertyIndexManager(nodeStore:NodeStoreSPI, relationshipStore:RelationStoreSPI, esClientAPI:ESClientAPI) extends PropertyIndexManager {
  // pls: Connect to the es cluster and impl the following functions.

  private val client = esClientAPI.client
  def close(): Unit ={
    esClientAPI.close()
  }
//TODO 构建索引batchSize可配置
  override def buildNodeIndex(label: String, propertyName: String): Future[Boolean] = {

    Future{
      val request: BulkRequest = new BulkRequest()
      var responses: BulkResponse = null
      val labelId = nodeStore.getLabelId(label).get
      val nodes = nodeStore.getNodesByLabel(labelId)
      val propertyId = nodeStore.getPropertyKeyId(propertyName).get
      var count = 0
      val arr_node = new ArrayBuffer[StoredNodeWithProperty]()
      var import_num = 0
      val listener: ActionListener[BulkResponse] = new ActionListener[BulkResponse]() {
        override def onResponse(response: BulkResponse): Unit = {
          import_num += 1000
          println("共计导入" + import_num + "条数据")
        }
        override def onFailure(e: Exception): Unit = {
          println(e.getMessage)
        }
      }
      var indexRequest: IndexRequest = null
      var updateRequest: UpdateRequest = null
      nodes.foreach(node => {
        arr_node(count) = node
        count += 1
        if (count == 10000) {
          for (item <- 0 to 9) {
            for (i <- item * 1000 to item * 1000 + 999) {
              val jsonMap = new java.util.HashMap[String, Object]()
              jsonMap.put(propertyName, arr_node(i).properties.get(propertyId).getOrElse("").asInstanceOf[Object])
              indexRequest = new IndexRequest().index(label.toLowerCase()).id(arr_node(i).id.toString).source(jsonMap)
              updateRequest = new UpdateRequest().index(label.toLowerCase()).id(arr_node(i).id.toString)
                .doc(jsonMap).upsert(indexRequest)
              request.add(updateRequest)
            }
            client.bulkAsync(request, RequestOptions.DEFAULT, listener)
            request.requests().clear()
          }
          count = 0
        }
      })
      for (item <- 0 to count - 1) {
        val jsonMap = new java.util.HashMap[String, Object]()
        jsonMap.put(propertyName, arr_node(item).properties.get(propertyId).getOrElse("").asInstanceOf[Object])
        indexRequest = new IndexRequest().index(label.toLowerCase()).id(arr_node(item).id.toString).source(jsonMap)
        updateRequest = new UpdateRequest().index(label.toLowerCase()).id(arr_node(item).id.toString)
          .doc(jsonMap).upsert(indexRequest)
        request.add(updateRequest)
      }
      if (request.numberOfActions() != 0) {
        responses = client.bulk(request, RequestOptions.DEFAULT)
      }
      !responses.hasFailures
    }

  }

  override def buildNodeIndex(labelId: Int, propertyId: Int): Future[Boolean] = {
    Future{
      val request: BulkRequest = new BulkRequest()
      var responses: BulkResponse = null
      val label = nodeStore.getLabelName(labelId).get
      val propertyName = nodeStore.getPropertyKeyName(propertyId).get
      val nodes = nodeStore.getNodesByLabel(labelId)
      var count = 0
      val arr_node = new ArrayBuffer[StoredNodeWithProperty]()
      var import_num = 0
      val listener: ActionListener[BulkResponse] = new ActionListener[BulkResponse]() {
        override def onResponse(response: BulkResponse): Unit = {
          import_num += 1000
          println("共计导入" + import_num + "条数据")
        }

        override def onFailure(e: Exception): Unit = {
          println(e.getMessage)
        }
      }
      var indexRequest: IndexRequest = null
      var updateRequest: UpdateRequest = null
      nodes.foreach(node => {
        arr_node(count) = node
        count += 1
        if (count == 10000) {
          for (item <- 0 to 9) {
            for (i <- item * 1000 to item * 1000 + 999) {
              val jsonMap = new java.util.HashMap[String, Object]()
              jsonMap.put(propertyName, arr_node(i).properties.get(propertyId).getOrElse("").asInstanceOf[Object])
              indexRequest = new IndexRequest().index(label.toLowerCase()).id(arr_node(i).id.toString).source(jsonMap)
              updateRequest = new UpdateRequest().index(label.toLowerCase()).id(arr_node(i).id.toString)
                .doc(jsonMap).upsert(indexRequest)
              request.add(updateRequest)
            }
            client.bulkAsync(request, RequestOptions.DEFAULT, listener)
            request.requests().clear()
          }
          count = 0
        }
      })
      for (item <- 0 to count - 1) {
        val jsonMap = new java.util.HashMap[String, Object]()
        jsonMap.put(propertyName, arr_node(item).properties.get(propertyId).getOrElse("").asInstanceOf[Object])
        indexRequest = new IndexRequest().index(label.toLowerCase()).id(arr_node(item).id.toString).source(jsonMap)
        updateRequest = new UpdateRequest().index(label.toLowerCase()).id(arr_node(item).id.toString)
          .doc(jsonMap).upsert(indexRequest)
        request.add(updateRequest)
      }
      if (request.numberOfActions() != 0) {
        responses = client.bulk(request, RequestOptions.DEFAULT)
      }
      !responses.hasFailures
    }

  }

  override def buildRelationIndex(typeName: String, propertyName: String): Future[Boolean] ={

    Future{
      val request: BulkRequest = new BulkRequest()
      var responses: BulkResponse = null

      val relationTypeId = relationshipStore.getRelationTypeId(typeName).get
      val relationIds = relationshipStore.getRelationIdsByRelationType(relationTypeId)
      val propertyId = relationshipStore.getPropertyKeyId(propertyName).get

      var count = 0
      val arr_relaId = new Array[StoredRelationshipWithProperty](10000)
      var import_num = 0
      val listener: ActionListener[BulkResponse] = new ActionListener[BulkResponse]() {
        override def onResponse(response: BulkResponse): Unit = {
          import_num += 1000
          println("共计导入" + import_num + "条数据")
        }

        override def onFailure(e: Exception): Unit = {
          println(e.getMessage)
        }
      }

      relationIds.foreach(relationId => {
        val relation = relationshipStore.getRelationById(relationId).get
        arr_relaId(count) = relation
        count += 1
        if (count == 10000) {
          for (item <- 0 to 9) {
            for (i <- item * 1000 to item * 1000 + 999) {
              val jsonMap = new java.util.HashMap[String, Object]()
              jsonMap.put(propertyName, arr_relaId(i).properties.get(propertyId).getOrElse("").asInstanceOf[Object])
              val indexRequest = new IndexRequest().index(typeName.toLowerCase()).id(arr_relaId(i).id.toString).source(jsonMap)
              val updateRequest = new UpdateRequest().index(typeName.toLowerCase()).id(arr_relaId(i).id.toString).doc(jsonMap)
              updateRequest.upsert(indexRequest)
              request.add(updateRequest)
            }
            client.bulkAsync(request, RequestOptions.DEFAULT, listener)
            request.requests().clear()
          }
          count = 0
        }
      })
      for (i <- 0 to count - 1) {
        val jsonMap = new java.util.HashMap[String, Object]()
        jsonMap.put(propertyName, arr_relaId(i).properties.get(propertyId).getOrElse("").asInstanceOf[Object])
        val indexRequest = new IndexRequest().index(typeName.toLowerCase()).id(arr_relaId(i).id.toString).source(jsonMap)
        val updateRequest = new UpdateRequest().index(typeName.toLowerCase()).id(arr_relaId(i).id.toString).doc(jsonMap)
        updateRequest.upsert(indexRequest)
        request.add(updateRequest)
      }
      if (request.numberOfActions() != 0) {
        responses = client.bulk(request, RequestOptions.DEFAULT)
      }
      !responses.hasFailures
    }
  }

//  val label = relationshipStore.getRelationTypeName(typeId).get
//  val relationIds = relationshipStore.getRelationIdsByRelationType(typeId)
//  val propertyName = relationshipStore.getPropertyKeyName(propertyId).get
  override def buildRelationIndex(typeId: Int,propertyId: Int): Future[Boolean] = {
    Future{
      val request: BulkRequest = new BulkRequest()
      var responses: BulkResponse = null

      val typeName = relationshipStore.getRelationTypeName(typeId).get
      val relationIds = relationshipStore.getRelationIdsByRelationType(typeId)
      val propertyName = relationshipStore.getPropertyKeyName(propertyId).get

      var count = 0
      val arr_relaId = new Array[StoredRelationshipWithProperty](10000)
      var import_num = 0
      val listener: ActionListener[BulkResponse] = new ActionListener[BulkResponse]() {
        override def onResponse(response: BulkResponse): Unit = {
          import_num += 1000
          println("共计导入" + import_num + "条数据")
        }

        override def onFailure(e: Exception): Unit = {
          println(e.getMessage)
        }
      }

      relationIds.foreach(relationId => {
        val relation = relationshipStore.getRelationById(relationId).get
        arr_relaId(count) = relation
        count += 1
        if (count == 10000) {
          for (item <- 0 to 9) {
            for (i <- item * 1000 to item * 1000 + 999) {
              val jsonMap = new java.util.HashMap[String, Object]()
              jsonMap.put(propertyName, arr_relaId(i).properties.get(propertyId).getOrElse("").asInstanceOf[Object])
              val indexRequest = new IndexRequest().index(typeName.toLowerCase()).id(arr_relaId(i).id.toString).source(jsonMap)
              val updateRequest = new UpdateRequest().index(typeName.toLowerCase()).id(arr_relaId(i).id.toString).doc(jsonMap)
              updateRequest.upsert(indexRequest)
              request.add(updateRequest)
            }
            client.bulkAsync(request, RequestOptions.DEFAULT, listener)
            request.requests().clear()
          }
          count = 0
        }
      })
      for (i <- 0 to count - 1) {
        val jsonMap = new java.util.HashMap[String, Object]()
        jsonMap.put(propertyName, arr_relaId(i).properties.get(propertyId).getOrElse("").asInstanceOf[Object])
        val indexRequest = new IndexRequest().index(typeName.toLowerCase()).id(arr_relaId(i).id.toString).source(jsonMap)
        val updateRequest = new UpdateRequest().index(typeName.toLowerCase()).id(arr_relaId(i).id.toString).doc(jsonMap)
        updateRequest.upsert(indexRequest)
        request.add(updateRequest)
      }
      if (request.numberOfActions() != 0) {
        responses = client.bulk(request, RequestOptions.DEFAULT)
      }
      !responses.hasFailures
    }
  }

  override def hasIndex(label: String, propertyNames: Seq[String]): Boolean = {
    for(propertyName <- propertyNames){
      val result = esClientAPI.hasIndexProperty(label,propertyName)
      if(result==false){
        return false
      }
    }
    true
  }

  override def dropIndex(label: String, propertyName: String): Future[Boolean] = {

    Future{
      esClientAPI.reindexDropProperty(label,label+"_temp",propertyName)
      esClientAPI.dropIndex(label)
      esClientAPI.createAlias(label+"_temp",label)
      //      ESClientAPI.reindex(label+"_temp",label)
      //      ESClientAPI.dropIndex(label+"_temp")
      true
    }

  }

  override def searchNodeIdsByIndex(label: String, properties: Map[String, Any]): Iterator[Long] = {
    val nodeIds = esClientAPI.searchIdByProperty(label,properties)
    nodeIds
  }

  override def searchNodesByIndex(label: String, properties: Map[String, Any]): Iterator[StoredNodeWithProperty] = {
    val nodeIds = esClientAPI.searchIdByProperty(label,properties)
    val nodeArr = new ArrayBuffer[StoredNodeWithProperty]()
    nodeIds.foreach(nodeId=>{
      nodeArr.append(nodeStore.getNodeById(nodeId).get)
    })
    nodeArr.toIterator
  }

  override def searchRelationshipIdsByIndex(typeName: String, properties: Map[String, Any]): Iterator[Long] = {
    val relaIds = esClientAPI.searchIdByProperty(typeName,properties)
    relaIds
  }

  override def searchRelationshipsByIndex(typeName: String, properties: Map[String, Any]): Iterator[StoredRelationshipWithProperty] = {
    val relationshipIds = esClientAPI.searchIdByProperty(typeName,properties)
    val relationshipArr = new ArrayBuffer[StoredRelationshipWithProperty]()
    relationshipIds.foreach(relaId=>relationshipArr.append(relationshipStore.getRelationById(relaId).get))
    relationshipArr.toIterator
  }
}
