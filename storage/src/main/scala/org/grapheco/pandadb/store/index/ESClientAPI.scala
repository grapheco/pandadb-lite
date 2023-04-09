package org.grapheco.pandadb.store.index

import org.apache.http.HttpHost
import org.elasticsearch.action.admin.indices.alias.IndicesAliasesRequest
import org.elasticsearch.action.admin.indices.alias.IndicesAliasesRequest.AliasActions
import org.elasticsearch.action.admin.indices.delete.DeleteIndexRequest
import org.elasticsearch.action.admin.indices.exists.indices.IndicesExistsRequest
import org.elasticsearch.action.bulk.{BulkRequest, BulkResponse}
import org.elasticsearch.action.get.GetRequest
import org.elasticsearch.action.index.IndexRequest
import org.elasticsearch.action.search.{SearchRequest, SearchResponse, SearchScrollRequest}
import org.elasticsearch.client.indices.{CreateIndexRequest, GetIndexRequest}
import org.elasticsearch.client.{RequestOptions, RestClient, RestHighLevelClient}
import org.elasticsearch.common.unit.TimeValue
import org.elasticsearch.common.xcontent.XContentType
import org.elasticsearch.index.query.QueryBuilders
import org.elasticsearch.index.reindex.{BulkByScrollResponse, ReindexRequest}
import org.elasticsearch.script.Script
import org.elasticsearch.search.Scroll
import org.elasticsearch.search.builder.SearchSourceBuilder
import org.grapheco.pandadb.store.node.StoredNodeWithProperty
import org.grapheco.pandadb.util.Logging

import java.util
import scala.concurrent.Future


class ESClientAPI(ESHostName:String, port:Int) extends Logging{

  val client:RestHighLevelClient = new RestHighLevelClient(RestClient.builder(
    new HttpHost(ESHostName,port,"http"))
  )

  def getRestHighLevelClient(): RestHighLevelClient={
    client
  }
  def createIndex(indexName:String): Boolean ={
    val request = new CreateIndexRequest(indexName)

    val response = client.indices().create(request,RequestOptions.DEFAULT)
    val acknowledged = response.isAcknowledged
    acknowledged
  }

  def hasIndexProperty(Index: String, propertyName: String): Boolean ={
    val request = new GetIndexRequest(Index)
    val existsResponse = client.indices().exists(request,RequestOptions.DEFAULT)
    if(!existsResponse){
      return false
    }
    val response = client.indices().get(request, RequestOptions.DEFAULT)

    val sourceAsMap = response.getMappings.get(Index).sourceAsMap().get("properties")
    val propertyKeys = sourceAsMap.asInstanceOf[util.Map[String,Object]].keySet()
    propertyKeys.contains(propertyName)
  }
  def createAlias(Index:String,alias:String): Unit ={

    val request:IndicesAliasesRequest = new IndicesAliasesRequest()
    val aliasAction:AliasActions =
      new AliasActions(AliasActions.Type.ADD)
        .index(Index)
        .alias(alias);
    request.addAliasAction(aliasAction)
    client.indices().updateAliases(request, RequestOptions.DEFAULT)
  }
  def dropIndex(indexName:String): Boolean ={
    val request = new DeleteIndexRequest(indexName)
    val deleteIndexResponse = client.indices().delete(request, RequestOptions.DEFAULT)
    deleteIndexResponse.isAcknowledged
  }
  def reindex(sourceIndex:String,destIndex:String): Unit ={
    val request:ReindexRequest = new ReindexRequest()
    request.setSourceIndices(sourceIndex)
    request.setDestIndex(destIndex)
    val bulkResponse:BulkByScrollResponse = {
      client.reindex(request, RequestOptions.DEFAULT)
    }
  }
  def reindexDropProperty(sourceIndex:String,destIndex:String,propertyNames:Seq[String]): Unit ={
    val request:ReindexRequest = new ReindexRequest()
    request.setSourceIndices(sourceIndex)
    propertyNames.foreach(propertyName=>{
      request.setScript(new Script(s"if(ctx._source.containsKey('$propertyName')){ctx._source.remove('$propertyName')}"))
    })
    request.setDestIndex(destIndex)
    val bulkResponse:BulkByScrollResponse =
      client.reindex(request, RequestOptions.DEFAULT)
    println(bulkResponse.getStatus.toString)
  }
  def saveNodesIndexToES(nodes:Iterator[StoredNodeWithProperty],label:String,
                         propertyName:String,propertyId: Int,batchSize: Int): Boolean ={

    val request:BulkRequest = new BulkRequest()
    var responses: BulkResponse = null
    var count = 0
    nodes.foreach(node=>{
      request.add(new IndexRequest().index(label).id(node.id.toString).source(XContentType.JSON,propertyName,node.properties.get(propertyId)))
      count+=1
      if(count==batchSize){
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


  def searchIdByProperty(label:Seq[String],properties: Map[String, Any]): Iterator[Long]  ={
    logger.debug(label.mkString+" "+properties.mkString+" get id from elasticsearch")
    val searchRequest:SearchRequest = new SearchRequest(label:_*)
    val searchSourceBuilder:SearchSourceBuilder = new SearchSourceBuilder()

    val query = QueryBuilders
      .boolQuery()
    println(properties)
    for((k,v)<- properties){
      println((k,v))// TODO trim
      query.must(QueryBuilders.matchPhraseQuery(k,v))
    }
    searchSourceBuilder.query(query)

    searchRequest.source(searchSourceBuilder)
    val searchResponse:SearchResponse = client.search(searchRequest, RequestOptions.DEFAULT)
    searchResponse.getHits.getHits.map(x=>x.getId.toLong).toIterator
  }

  def searchScollIdByProperty(label:Seq[String],properties: Map[String, Any]): Iterator[Long]  ={

    val scroll= new Scroll(TimeValue.timeValueMinutes(1L))
    val searchRequest:SearchRequest = new SearchRequest(label:_*)
    searchRequest.scroll(scroll)

    val searchSourceBuilder: SearchSourceBuilder = new SearchSourceBuilder()

    val query = QueryBuilders
      .boolQuery()
    println(properties)
    for ((k, v) <- properties) {
      println((k, v))
      query.must(QueryBuilders.matchPhraseQuery(k, v))
    }
    searchSourceBuilder.query(query)

    searchSourceBuilder.size(5000)
    searchRequest.source(searchSourceBuilder)

    var searchResponse: SearchResponse = client.search(searchRequest, RequestOptions.DEFAULT)
    var searchHits = searchResponse.getHits.getHits
    var scrollId = searchResponse.getScrollId()

    while (searchHits!=null&&searchHits.length>0){
      val scollReaquest = new SearchScrollRequest(scrollId)
      scollReaquest.scroll(scroll)
      searchResponse = client.search(searchRequest,RequestOptions.DEFAULT)
      scrollId = searchResponse.getScrollId()
      searchHits = searchResponse.getHits.getHits
    }
    searchHits.map(x=>x.getId.toLong).toIterator
  }

  def close(): Unit ={
    client.close()
  }

}