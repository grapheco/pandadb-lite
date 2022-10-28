package org.grapheco.pandadb.store.index

import org.elasticsearch.action.bulk.{BulkRequest, BulkResponse}
import org.elasticsearch.action.get.GetRequest
import org.elasticsearch.action.index.IndexRequest
import org.elasticsearch.action.update.UpdateRequest
import org.elasticsearch.client.{RequestOptions, RestHighLevelClient}
import org.grapheco.pandadb.store.meta.DBNameMap
import org.grapheco.pandadb.store.node.{NodeStoreAPI, StoredNodeWithProperty}
import org.grapheco.pandadb.store.relationship.{RelationshipStoreAPI, StoredRelationshipWithProperty}
import org.grapheco.pandadb.store.storage.{KeyValueDB, RocksDBStorage}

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
class ESPropertyIndexManager(dbPath:String, ESHostName:String, ESPort:Int) extends PropertyIndexManager {
  // pls: Connect to the es cluster and impl the following functions.


  private var nodeMetaDB: KeyValueDB = _
  private var relationMetaDB: KeyValueDB = _

  private var nodeStore: NodeStoreAPI = _
  private var relationshipStore: RelationshipStoreAPI = _

  private var ESClientAPI:ESClientAPI = _
  private var client:RestHighLevelClient = _

  def init(): Unit ={
    nodeMetaDB = RocksDBStorage.getDB(s"${dbPath}/${DBNameMap.nodeMetaDB}")
    relationMetaDB = RocksDBStorage.getDB(s"${dbPath}/${DBNameMap.relationMetaDB}")

    nodeStore = new NodeStoreAPI(s"${dbPath}/${DBNameMap.nodeDB}", "default",
      s"${dbPath}/${DBNameMap.nodeLabelDB}", "default", nodeMetaDB)
    relationshipStore = new RelationshipStoreAPI(s"${dbPath}/${DBNameMap.relationDB}", "default",
      s"${dbPath}/${DBNameMap.inRelationDB}", "default", s"${dbPath}/${DBNameMap.outRelationDB}", "default",
      s"${dbPath}/${DBNameMap.relationLabelDB}", "default", relationMetaDB)
    ESClientAPI = new ESClientAPI(ESHostName,ESPort)
    client = ESClientAPI.client
  }
  def close(): Unit ={
    ESClientAPI.close()
  }
//  private val ESClientAPI = new ESClientAPI(ESHostName,ESPort)
//  val client:RestHighLevelClient = ESClientAPI.client


  override def buildNodeIndex(label: String, propertyName: String): Future[Boolean] = {

     Future{
      val request:BulkRequest = new BulkRequest()
      var responses: BulkResponse = null
      val labelId = nodeStore.getLabelId(label).get
      val nodes = nodeStore.getNodesByLabel(labelId)
      val propertyId = nodeStore.getPropertyKeyId(propertyName).get
//      println(propertyId)
      var count = 0
      nodes.foreach(node=>{
//        println(node)
        val jsonMap = new util.HashMap[String,Object]()
        jsonMap.put(propertyName, node.properties.get(propertyId).getOrElse("").asInstanceOf[Object])
        val getRequest:GetRequest = new GetRequest(
          label,
          node.id.toString)
        if(client.exists(getRequest,RequestOptions.DEFAULT)){
          request.add(new UpdateRequest().index(label).id(node.id.toString).doc(jsonMap))
        }else{
          request.add(new IndexRequest().index(label).id(node.id.toString).source(jsonMap))
        }
        count+=1
//        println(count)
        if(count==1000){
          responses = client.bulk(request, RequestOptions.DEFAULT)
          if(responses.hasFailures){
            Future.failed(new Exception(responses.getItems.mkString(",")))
          }
          request.requests().clear()
          count=0
        }
      })
       if(request.numberOfActions()!=0){
         responses = client.bulk(request, RequestOptions.DEFAULT)
       }
//       println(responses.toString)
      !responses.hasFailures
    }

  }

  override def buildNodeIndex(labelId: Int, propertyId: Int): Future[Boolean] = {
    Future{
      val request:BulkRequest = new BulkRequest()
      var responses: BulkResponse = null
      val nodes = nodeStore.getNodesByLabel(labelId)
      val propertyName = nodeStore.getPropertyKeyName(propertyId).get
      val labelName = nodeStore.getLabelName(labelId).get
      var count = 0
      nodes.foreach(node=>{

        val jsonMap = new util.HashMap[String,Object]()
        jsonMap.put(propertyName, node.properties.get(propertyId).getOrElse("").asInstanceOf[Object])
        val getRequest:GetRequest = new GetRequest(
          labelName,
          node.id.toString)
        if(client.exists(getRequest,RequestOptions.DEFAULT)){
          request.add(new UpdateRequest().index(labelName).id(node.id.toString).doc(jsonMap))
        }else{
          request.add(new IndexRequest().index(labelName).id(node.id.toString).source(jsonMap))
        }
        count+=1
        if(count==1000){
          responses = client.bulk(request, RequestOptions.DEFAULT)
          if(responses.hasFailures){
            Future.failed(new Exception(responses.getItems.mkString(",")))
          }
          request.requests().clear()
          count=0
        }
      })
      if(request.numberOfActions()!=0){
        responses = client.bulk(request, RequestOptions.DEFAULT)
      }
      !responses.hasFailures
    }

  }

  override def buildRelationIndex(typeName: String, propertyName: String): Future[Boolean] ={

    Future{
      val request:BulkRequest = new BulkRequest()
      var responses: BulkResponse = null

      val relationTypeId = relationshipStore.getRelationTypeId(typeName).get
//      println(relationTypeId)
      val relationIds = relationshipStore.getRelationIdsByRelationType(relationTypeId)
      val propertyId = relationshipStore.getPropertyKeyId(propertyName).get

      var count = 0
      relationIds.foreach(relationId=>{
        val relation = relationshipStore.getRelationById(relationId).get
//        println(relation)
        val jsonMap = new util.HashMap[String,Object]()
        jsonMap.put(propertyName, relation.properties.get(propertyId).getOrElse("").asInstanceOf[Object])

        val getRequest:GetRequest = new GetRequest(
          typeName,
          relation.id.toString)
        if(client.exists(getRequest,RequestOptions.DEFAULT)){
          request.add(new UpdateRequest().index(typeName).id(relation.id.toString).doc(jsonMap))
        }else{
          request.add(new IndexRequest().index(typeName).id(relation.id.toString).source(jsonMap))
        }
        count+=1
//        println(count)
        if(count==1000){
          responses = client.bulk(request, RequestOptions.DEFAULT)
          if(responses.hasFailures){
            Future.failed(new Exception(responses.getItems.mkString(",")))
          }
          request.requests().clear()
          count=0
        }
      })
      if(request.numberOfActions()!=0){
        responses = client.bulk(request, RequestOptions.DEFAULT)
      }
      !responses.hasFailures
    }
  }

  override def buildRelationIndex(typeId: Int,propertyId: Int): Future[Boolean] = {
    Future{
      val request:BulkRequest = new BulkRequest()
      var responses: BulkResponse = null
      val label = relationshipStore.getRelationTypeName(typeId).get
      val relationIds = relationshipStore.getRelationIdsByRelationType(typeId)
      val propertyName = relationshipStore.getPropertyKeyName(propertyId).get
      var count = 0
      relationIds.foreach(relationId=>{
        val relation = relationshipStore.getRelationById(relationId).get

        val jsonMap = new util.HashMap[String,Object]()
        jsonMap.put(propertyName, relation.properties.get(propertyId).getOrElse("").asInstanceOf[Object])

        val getRequest:GetRequest = new GetRequest(
          label,
          relation.id.toString)
        if(client.exists(getRequest,RequestOptions.DEFAULT)){
          request.add(new UpdateRequest().index(label).id(relation.id.toString).doc(jsonMap))
        }else{
          request.add(new IndexRequest().index(label).id(relation.id.toString).source(jsonMap))
        }
        count+=1
        if(count==1000){
          responses = client.bulk(request, RequestOptions.DEFAULT)
          if(responses.hasFailures){
            Future.failed(new Exception(responses.getItems.mkString(",")))
          }
          request.requests().clear()
          count=0
        }
      })
      if(request.numberOfActions()!=0){
        responses = client.bulk(request, RequestOptions.DEFAULT)
      }
      !responses.hasFailures
    }
  }

  override def hasIndex(label: String, propertyName: String): Boolean = {
    val result = ESClientAPI.hasIndexProperty(label,propertyName)
    result
  }

  override def dropIndex(label: String, propertyName: String): Future[Boolean] = {

    Future{
      ESClientAPI.reindexDropProperty(label,label+"_temp",propertyName)
      ESClientAPI.dropIndex(label)
      ESClientAPI.createAlias(label+"_temp",label)
//      ESClientAPI.reindex(label+"_temp",label)
//      ESClientAPI.dropIndex(label+"_temp")
      true
    }

  }

  override def searchNodeIdsByIndex(label: String, propertyName: String, propertyValue: Any): Iterator[Long] = {
    val nodeIds = ESClientAPI.searchIdByProperty(label,propertyName,propertyValue)
    nodeIds
  }

  override def searchNodesByIndex(label: String, propertyName: String, propertyValue: Any): Iterator[StoredNodeWithProperty] = {
    val nodeIds = ESClientAPI.searchIdByProperty(label,propertyName,propertyValue)
    val nodeArr = new ArrayBuffer[StoredNodeWithProperty]()
    nodeIds.foreach(nodeId=>{
      nodeArr.append(nodeStore.getNodeById(nodeId).get)
    })
    nodeArr.toIterator
  }

  override def searchRelationshipIdsByIndex(typeName: String, propertyName: String, propertyValue: Any): Iterator[Long] = {
    val relaIds = ESClientAPI.searchIdByProperty(typeName,propertyName,propertyValue)
    relaIds
  }

  override def searchRelationshipsByIndex(typeName: String, propertyName: String, propertyValue: Any): Iterator[StoredRelationshipWithProperty] = {
    val relationshipIds = ESClientAPI.searchIdByProperty(typeName,propertyName,propertyValue)
    val relationshipArr = new ArrayBuffer[StoredRelationshipWithProperty]()
    relationshipIds.foreach(relaId=>relationshipArr.append(relationshipStore.getRelationById(relaId).get))
    relationshipArr.toIterator
  }
}

