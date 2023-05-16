package org.grapheco.pandadb.store.index

import org.elasticsearch.action.ActionListener
import org.elasticsearch.action.bulk.{BulkRequest, BulkResponse}
import org.elasticsearch.action.index.IndexRequest
import org.elasticsearch.action.update.UpdateRequest
import org.elasticsearch.client.RequestOptions
import org.grapheco.pandadb.exception.NotConfigIndexManagerException
import org.grapheco.pandadb.store.node.{NodeStoreSPI, StoredNodeWithProperty}
import org.grapheco.pandadb.store.relationship.{RelationStoreSPI, StoredRelationshipWithProperty}
import org.grapheco.pandadb.util.Logging

import java.lang.Thread.sleep
import java.util.UUID
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.Future
/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 13:28 2022/10/23
 * @Modified By:
 */
class ESPropertyIndexManager(nodeStore:NodeStoreSPI, relationshipStore:RelationStoreSPI, esClientAPI:ESClientAPI)
  extends PropertyIndexManager with Logging {
  // pls: Connect to the es cluster and impl the following functions.

  private val client = if(esClientAPI==null) null else esClientAPI.client
  def close(): Unit ={
    esClientAPI.close()
  }
  //TODO build Index batchSize Configurable
  override def buildNodeIndex(label: String, propertyName: String): Future[Boolean] = {
    if(client==null) throw NotConfigIndexManagerException("No external indexing engine configured")
    Future{
      val request: BulkRequest = new BulkRequest()
      var responses: BulkResponse = null
      val labelId = nodeStore.getLabelId(label).get
      val nodes = nodeStore.getNodesByLabel(labelId)
      val propertyId = nodeStore.getPropertyKeyId(propertyName).get
      var count = 0
      val arr_node = new Array[StoredNodeWithProperty](10000)
      var import_num = 0
      @volatile
      var import_num_request = 0
      var request_num = 0
      val listener: ActionListener[BulkResponse] = new ActionListener[BulkResponse]() {
        override def onResponse(response: BulkResponse): Unit = {
          import_num += 1000
          val import_num_request_l = import_num_request + 1000
          logger.info("total import" + import_num + "data items" + " batch import" + import_num_request_l + "data items")
          import_num_request += 1000
        }

        override def onFailure(e: Exception): Unit = {
          println(e.getMessage)
        }
      }
      var indexRequest: IndexRequest = null
      var updateRequest: UpdateRequest = null
      var startTime = System.currentTimeMillis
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
            request_num += 1000
            request.requests().clear()
            while (request_num == 500000 && import_num_request < 500000) {
              sleep(1000)
            }
            if (import_num_request == 500000 && request_num == 500000) {
              import_num_request = 0
              request_num = 0
              val endTime = System.currentTimeMillis
              val useTime = (endTime - startTime) / 1000.0
              logger.info("Time consuming of import 5000000 data items :" + useTime)
              startTime = System.currentTimeMillis
            }
          }
          count = 0
        }
      })
      logger.info(s"$count pieces of data remaining")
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
    if(client==null) throw NotConfigIndexManagerException("No external indexing engine configured")
    Future{
      val label = nodeStore.getLabelName(labelId).get
      val propertyName = nodeStore.getPropertyKeyName(propertyId).get
      val request: BulkRequest = new BulkRequest()
      var responses: BulkResponse = null
      val nodes = nodeStore.getNodesByLabel(labelId)
      var count = 0
      val arr_node = new Array[StoredNodeWithProperty](10000)
      var import_num = 0
      @volatile
      var import_num_request = 0
      var request_num = 0
      val listener: ActionListener[BulkResponse] = new ActionListener[BulkResponse]() {
        override def onResponse(response: BulkResponse): Unit = {
          import java.text.SimpleDateFormat
          import java.util.Date
          val formatter = new SimpleDateFormat("yyyy-MM-dd 'at' HH:mm:ss z")
          val date = new Date(System.currentTimeMillis)
          import_num += 1000
          val import_num_request_l = import_num_request + 1000
          println(formatter.format(date) + " total import" + import_num + "data items" + " batch import" + import_num_request_l + "data items")
          import_num_request += 1000
        }

        override def onFailure(e: Exception): Unit = {
          println(e.getMessage)
        }
      }
      var indexRequest: IndexRequest = null
      var updateRequest: UpdateRequest = null
      var startTime = System.currentTimeMillis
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
            request_num += 1000
            request.requests().clear()
            while (request_num == 500000 && import_num_request < 500000) {
              sleep(1000)
            }
            if (import_num_request == 500000 && request_num == 500000) {
              import_num_request = 0
              request_num = 0
              val endTime = System.currentTimeMillis
              val useTime = (endTime - startTime) / 1000.0
              println("Time consuming of import 5000000 data items :" + useTime)
              startTime = System.currentTimeMillis
            }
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
    if(client==null) throw NotConfigIndexManagerException("No external indexing engine configured")
    Future{
      val request: BulkRequest = new BulkRequest()
      var responses: BulkResponse = null

      val relationTypeId = relationshipStore.getRelationTypeId(typeName).get
      val relationIds = relationshipStore.getRelationIdsByRelationType(relationTypeId)
      val propertyId = relationshipStore.getPropertyKeyId(propertyName).get

      var count = 0
      val arr_relaId = new Array[StoredRelationshipWithProperty](10000)
      var import_num = 0

      @volatile
      var import_num_request = 0
      var request_num = 0

      val listener: ActionListener[BulkResponse] = new ActionListener[BulkResponse]() {
        override def onResponse(response: BulkResponse): Unit = {
          import java.text.SimpleDateFormat
          import java.util.Date
          val formatter = new SimpleDateFormat("yyyy-MM-dd 'at' HH:mm:ss z")
          val date = new Date(System.currentTimeMillis)
          import_num += 1000
          val import_num_request_l = import_num_request + 1000
          println(formatter.format(date) + " total import" + import_num + "data items" + " batch import" + import_num_request_l + "data items")
          import_num_request += 1000
        }

        override def onFailure(e: Exception): Unit = {
          println(e.getMessage)
        }
      }

      var startTime = System.currentTimeMillis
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

            request_num += 1000
            request.requests().clear()
            while (request_num == 500000 && import_num_request < 500000) {

              sleep(1000)
            }
            if (import_num_request == 500000 && request_num == 500000) {
              import_num_request = 0
              request_num = 0
              val endTime = System.currentTimeMillis
              val useTime = (endTime - startTime) / 1000.0
              println("Time consuming of import 5000000 data items :" + useTime)
              startTime = System.currentTimeMillis
            }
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

  override def buildRelationIndex(typeId: Int,propertyId: Int): Future[Boolean] = {
    if(client==null) throw NotConfigIndexManagerException("No external indexing engine configured")
    Future{
      val request: BulkRequest = new BulkRequest()
      var responses: BulkResponse = null

      val typeName = relationshipStore.getRelationTypeName(typeId).get
      val propertyName = relationshipStore.getPropertyKeyName(propertyId).get
      val relationIds = relationshipStore.getRelationIdsByRelationType(typeId)


      var count = 0
      val arr_relaId = new Array[StoredRelationshipWithProperty](10000)
      var import_num = 0

      @volatile
      var import_num_request = 0
      var request_num = 0

      val listener: ActionListener[BulkResponse] = new ActionListener[BulkResponse]() {
        override def onResponse(response: BulkResponse): Unit = {
          import java.text.SimpleDateFormat
          import java.util.Date
          val formatter = new SimpleDateFormat("yyyy-MM-dd 'at' HH:mm:ss z")
          val date = new Date(System.currentTimeMillis)
          import_num += 1000
          val import_num_request_l = import_num_request + 1000
          println(formatter.format(date) + " total import" + import_num + "data items" + " batch import" + import_num_request_l + "data items")
          import_num_request += 1000
        }

        override def onFailure(e: Exception): Unit = {
          println(e.getMessage)
        }
      }

      var startTime = System.currentTimeMillis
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

            request_num += 1000
            request.requests().clear()
            while (request_num == 500000 && import_num_request < 500000) {

              sleep(1000)
            }
            if (import_num_request == 500000 && request_num == 500000) {
              import_num_request = 0
              request_num = 0
              val endTime = System.currentTimeMillis
              val useTime = (endTime - startTime) / 1000.0
              println("Time consuming of import 5000000 data items :" + useTime)
              startTime = System.currentTimeMillis
            }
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

  override def hasIndex(labels: Seq[String], propertyNames: Seq[String]): Boolean = {
    if(esClientAPI==null){
      return false
    }
    if (labels.length == 0 || propertyNames.length == 0) {
      return false
    }
    for(label <- labels){
      for (propertyName <- propertyNames) {
        val result = esClientAPI.hasIndexProperty(label, propertyName)
        if (result == false) {
          return false //TODO bug
        }
      }
    }
    true
  }

  override def dropIndex(label: String, propertyNames: Seq[String]): Future[Boolean] = {
    println("删除索引"+label)
    Future{
      val suffix = UUID.randomUUID()
      esClientAPI.reindexDropProperty(label,label+s"_$suffix",propertyNames)
      esClientAPI.dropIndex(label)
      esClientAPI.createAlias(label+s"_$suffix",label)
      true
    }

  }

  override def searchNodeIdsByIndex(label:Seq[String],properties: Map[String, Any]): Iterator[Long] = {
    val nodeIds = esClientAPI.searchIdByProperty(label, properties)
    nodeIds
  }

  override def searchNodesByIndex(label:Seq[String],properties: Map[String, Any]): Iterator[StoredNodeWithProperty] = {
    val nodeIds = esClientAPI.searchIdByProperty(label,properties)
    val nodeArr = new ArrayBuffer[StoredNodeWithProperty]()
    nodeIds.foreach(nodeId=>{
      nodeArr.append(nodeStore.getNodeById(nodeId).get)
    })
    nodeArr.toIterator
  }

  override def searchRelationshipIdsByIndex(typeName: Seq[String],properties: Map[String, Any]): Iterator[Long] = {
    val relaIds = esClientAPI.searchIdByProperty(typeName,properties)
    relaIds
  }

  override def searchRelationshipsByIndex(typeName:Seq[String],properties: Map[String, Any]): Iterator[StoredRelationshipWithProperty] = {
    val relationshipIds = esClientAPI.searchIdByProperty(typeName,properties)
    val relationshipArr = new ArrayBuffer[StoredRelationshipWithProperty]()
    relationshipIds.foreach(relaId=>relationshipArr.append(relationshipStore.getRelationById(relaId).get))
    relationshipArr.toIterator
  }
}
