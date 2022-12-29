package org.grapheco.pandadb.buildIndex

import org.elasticsearch.action.ActionListener
import org.elasticsearch.action.bulk.{BulkRequest, BulkResponse}
import org.elasticsearch.action.get.GetRequest
import org.elasticsearch.action.index.IndexRequest
import org.elasticsearch.action.update.UpdateRequest
import org.elasticsearch.client.RequestOptions
import org.grapheco.pandadb.store.index.ESClientAPI
import org.grapheco.pandadb.store.node.{NodeStoreAPI, StoredNodeWithProperty}
import org.grapheco.pandadb.store.relationship.{RelationshipStoreAPI, StoredRelationshipWithProperty}
import org.grapheco.pandadb.store.storage.RocksDBStorage
import org.grapheco.pandadb.store.meta.DBNameMap
import org.grapheco.pandadb.store.index.ESPropertyIndexManager
import org.junit.{After, Test}

import java.lang.Thread.sleep
import java.text.DecimalFormat
import scala.util.Success
import scala.io.Source
import scala.concurrent.ExecutionContext.Implicits.global
import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer

class ESPropertyIndexManagerTest {

  // todo: @rh, pls use relevant path.
  // todo: Do not execute performance tests or time consuming tests by Junit.
  val dataPath = "/data/renhao/ldbc100/ldbc100.db"
  val nodeMetaDB = RocksDBStorage.getDB(s"${dataPath}/${DBNameMap.nodeMetaDB}")
  val relationMetaDB = RocksDBStorage.getDB(s"${dataPath}/${DBNameMap.relationMetaDB}")

  val nodeStore = new NodeStoreAPI(s"${dataPath}/${DBNameMap.nodeDB}", "default",
    s"${dataPath}/${DBNameMap.nodeLabelDB}", "default", nodeMetaDB)
  val relationStore = new RelationshipStoreAPI(s"${dataPath}/${DBNameMap.relationDB}", "default",
    s"${dataPath}/${DBNameMap.inRelationDB}", "default", s"${dataPath}/${DBNameMap.outRelationDB}", "default",
    s"${dataPath}/${DBNameMap.relationLabelDB}", "default", relationMetaDB)

  val esClientAPI = new ESClientAPI("10.0.82.141",9200)
  val esPropertyIndexManager = new ESPropertyIndexManager(nodeStore,relationStore,esClientAPI)

  val client = esClientAPI.client

  @Test
  def testNodeIndexBuild(): Unit ={
    val label ="person"
    val propertyName = "firstName"
    val request: BulkRequest = new BulkRequest()
    var responses: BulkResponse = null
    val labelId = nodeStore.getLabelId(label).get
    val nodes = nodeStore.getNodesByLabel(labelId)
    val propertyId = nodeStore.getPropertyKeyId(propertyName).get
    var count = 0
    nodes.foreach(node => {
      val jsonMap = new java.util.HashMap[String, Object]()
      jsonMap.put(propertyName, node.properties.get(propertyId).getOrElse("").asInstanceOf[Object])
      val getRequest: GetRequest = new GetRequest(
        label,
        node.id.toString)
      if (client.exists(getRequest, RequestOptions.DEFAULT)) {
        request.add(new UpdateRequest().index(label.toLowerCase()).id(node.id.toString).doc(jsonMap))
      } else {
        request.add(new IndexRequest().index(label.toLowerCase()).id(node.id.toString).source(jsonMap))
      }
      count += 1
      if (count == 10) {
        responses = client.bulk(request, RequestOptions.DEFAULT)
        request.requests().clear()
        count = 0
      }
    })
    if (request.numberOfActions() != 0) {
      responses = client.bulk(request, RequestOptions.DEFAULT)
    }
    !responses.hasFailures
  }

  @Test
  def testNodeIndexBuildTime(): Unit ={
    val label = "person"
    val propertyName = "firstName"
    val request: BulkRequest = new BulkRequest()
    var responses: BulkResponse = null
    val labelId = nodeStore.getLabelId(label).get
    val nodes = nodeStore.getNodesByLabel(labelId)
    val propertyId = nodeStore.getPropertyKeyId(propertyName).get
    var count = 0
    var startTime = System.currentTimeMillis
    val df = new DecimalFormat("0.000")
    val arr_node = new Array[StoredNodeWithProperty](10000)

    var indexRequest:IndexRequest = null
    var updateRequest:UpdateRequest = null
    nodes.foreach(node => {
      arr_node(count)=node
      count += 1
      if (count == 10000) {
        println(count)

        val endTime = System.currentTimeMillis
        val useTime = (endTime - startTime) / 1000.0
        println("从RocksDB取10000条数据 " + "use time:" + useTime)

        arr_node.foreach(arr_num=>{
          val jsonMap = new java.util.HashMap[String, Object]()
          jsonMap.put(propertyName, arr_num.properties.get(propertyId).getOrElse("").asInstanceOf[Object])

          indexRequest = new IndexRequest().index(label.toLowerCase()).id(arr_num.id.toString).source(jsonMap)
          updateRequest = new UpdateRequest().index(label.toLowerCase()).id(arr_num.id.toString)
            .doc(jsonMap).upsert(indexRequest)
          request.add(updateRequest)
        })
        val endTime2 = System.currentTimeMillis
        val useTime2 = (endTime2 - startTime) / 1000.0
        println("将10000条数据加入request " + "use time:" + df.format(useTime2 - useTime))
        responses = client.bulk(request, RequestOptions.DEFAULT)

        val endTime1 = System.currentTimeMillis
        val useTime1 = (endTime1 - startTime) / 1000.0
        println("将10000条数据插入es " + "use time:" + df.format(useTime1-useTime-useTime2))
        request.requests().clear()
        startTime = System.currentTimeMillis
        count = 0
      }
    })

    for (item <- 0 to count-1){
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

  @Test
  def testNodeIndexBuildTimeAsync(): Unit = {
    val label = "person"
    val propertyName = "firstName"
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
        import java.text.SimpleDateFormat
        import java.util.Date
        val formatter = new SimpleDateFormat("yyyy-MM-dd 'at' HH:mm:ss z")
        val date = new Date(System.currentTimeMillis)
        import_num += 1000
        val import_num_request_l = import_num_request + 1000
        println(formatter.format(date) + " 共计导入" + import_num + "条数据" + " 批次导入" + import_num_request_l + "条数据")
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
            println("导入5000000数据耗时：" + useTime)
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

  @Test
  def testRelationshipBuild(): Unit ={

    val typeName = "hasCreator"
    val propertyName = "creationDate"
    val request: BulkRequest = new BulkRequest()
    var responses: BulkResponse = null

    val relationTypeId = relationStore.getRelationTypeId(typeName).get
    //      println(relationTypeId)
    val relationIds = relationStore.getRelationIdsByRelationType(relationTypeId)
    val propertyId = relationStore.getPropertyKeyId(propertyName).get

    var count = 0
    val arr_relaId = new Array[StoredRelationshipWithProperty](10000)

    var startTime = System.currentTimeMillis
    val df = new DecimalFormat("0.000")

    relationIds.foreach(relationId => {
      val relation = relationStore.getRelationById(relationId).get
      arr_relaId(count) = relation
      count += 1
      if (count == 10000) {
        println(10000)
        val endTime = System.currentTimeMillis
        val useTime = (endTime - startTime) / 1000.0
        println("从RocksDB取10000条数据 " + "use time:" + useTime)


        arr_relaId.foreach(relation_num=>{

          val jsonMap = new java.util.HashMap[String, Object]()
          jsonMap.put(propertyName, relation_num.properties.get(propertyId).getOrElse("").asInstanceOf[Object])

          val getRequest: GetRequest = new GetRequest(
            typeName,
            relation_num.id.toString)

          val indexRequest = new IndexRequest().index(typeName.toLowerCase()).id(relation_num.id.toString).source(jsonMap)
          val updateRequest = new UpdateRequest().index(typeName.toLowerCase()).id(relation_num.id.toString).doc(jsonMap)
          updateRequest.upsert(indexRequest)
          request.add(updateRequest)
        })

        responses = client.bulk(request, RequestOptions.DEFAULT)
        val endTime1 = System.currentTimeMillis
        val useTime1 = (endTime1 - startTime) / 1000.0
        println("将10000条数据插入es " + "use time:" + df.format(useTime1 - useTime))
        request.requests().clear()
        count = 0
        startTime = System.currentTimeMillis
      }
    })
    if (request.numberOfActions() != 0) {
      responses = client.bulk(request, RequestOptions.DEFAULT)
    }
    !responses.hasFailures

  }

  @Test
  def testRelationshipBuildAsync(): Unit = {
    val typeName = "knows"
    val propertyName = "creationDate"
    val request: BulkRequest = new BulkRequest()
    var responses: BulkResponse = null

    val relationTypeId = relationStore.getRelationTypeId(typeName).get
    val relationIds = relationStore.getRelationIdsByRelationType(relationTypeId)
    val propertyId = relationStore.getPropertyKeyId(propertyName).get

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
        println(formatter.format(date) + " 共计导入" + import_num + "条数据" + " 批次导入" + import_num_request_l + "条数据")
        import_num_request += 1000
      }

      override def onFailure(e: Exception): Unit = {
        println(e.getMessage)
      }
    }

    var startTime = System.currentTimeMillis
    relationIds.foreach(relationId => {
      val relation = relationStore.getRelationById(relationId).get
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
            println("导入5000000数据耗时：" + useTime)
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

  @Test
  def getRelationship(): Unit ={
    val relationshipId = relationStore.getRelationTypeId("workAt")
    val relationshipIds = relationStore.getRelationIdsByRelationType(relationshipId.get)
    //    val relationship = relationStore.getRelationById()
    relationshipIds.take(5).foreach(x=>{
      println(relationStore.getRelationById(x).get)
    })
  }

  @Test
  def buildNodeIndexFromCSV(): Unit = {
    val lablel = "forum"
    val property_key = "title"

    val request: BulkRequest = new BulkRequest()
    var responses: BulkResponse = null

    val csvFile = Source.fromFile("/data/forum-output.csv").getLines()
    val headString = csvFile.next()
    println(headString)
    val headArray = headString.split("\\|")
    val head_map = new mutable.HashMap[String, Int]()
    var index = 0
    headArray.foreach(x => {
      head_map.put(x.split(":")(0), index)
      index += 1
    })
    println(head_map)
    println("-----------------------------------------------------------")
    var count = 0
    var startTime = System.currentTimeMillis
    val arr = new ArrayBuffer[Array[String]]()
    csvFile.foreach(x => {

      val valueArray = x.split("\\|")
      arr.append(valueArray)


      count+=1
      if(count==10000){
        println(count)
        val endTime = System.currentTimeMillis
        val useTime = (endTime - startTime) / 1000.0
        println("将1000条数据从csv读取 " + "use time:" + useTime)

        arr.foreach(arr_num=>{
          //          val getRequest: GetRequest = new GetRequest(
          //            lablel,
          //            arr_num(head_map.get("id").get)
          //          )

          val jsonMap = new java.util.HashMap[String, Object]()
          jsonMap.put(property_key, arr_num(head_map.get(property_key).get))
          val indexRequest = new IndexRequest().index(lablel.toLowerCase()).id(arr_num(head_map.get("id").get)).source(jsonMap)
          val updateRequest = new UpdateRequest().index(lablel.toLowerCase()).id(arr_num(head_map.get("id").get)).doc(jsonMap)
          updateRequest.upsert(indexRequest)
          request.add(updateRequest)
          //          if (client.exists(getRequest, RequestOptions.DEFAULT)) {
          //            request.add(new UpdateRequest().index(lablel.toLowerCase()).id(arr_num(head_map.get("id").get)).doc(jsonMap))
          //          } else {
          //            request.add(new IndexRequest().index(lablel.toLowerCase()).id(arr_num(head_map.get("id").get)).source(jsonMap))
          //          }
        })
        responses = client.bulk(request, RequestOptions.DEFAULT)
        request.requests().clear()
        count=0
        val endTime1 = System.currentTimeMillis
        val useTime1 = (endTime1 - startTime) / 1000.0
        println("将1000条数据插入es " + "use time:" + (useTime1 - useTime))
        startTime = System.currentTimeMillis

        arr.clear()
      }
      if (request.numberOfActions() != 0) {
        responses = client.bulk(request, RequestOptions.DEFAULT)
      }


    })

  }

}
