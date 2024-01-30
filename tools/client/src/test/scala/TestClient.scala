import org.grapheco.pandadb.client.{DataConversion, PandaDBDriver}
import org.grapheco.pandadb.util.{Logging, TimeUtil}
import org.junit.{AfterClass, BeforeClass, Test}
import org.neo4j.driver.{AuthTokens, Driver, GraphDatabase}

import scala.util.Sorting
import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer
import scala.io.Source
import TestClient.driver

object TestClient {
  val testConnectionPort = 7600
  val testConnectionHost = "10.0.82.143"
//  var client: PandaDBDriver = null

  var driver: Driver = _

  @BeforeClass
  def bet(): Unit = {
//    client = new PandaDBDriver(testConnectionHost, testConnectionPort)
    driver = GraphDatabase.driver("bolt://10.0.82.143:7688", AuthTokens.basic("neo4j", "admin"))
  }

  @AfterClass
  def aft(): Unit ={
//    client.shutdown()
    driver.close()
  }
}

class TestClient extends Logging{

  @Test
  def testm1(): Unit = {
    val client =  new PandaDBDriver(TestClient.testConnectionHost, TestClient.testConnectionPort)
//    val result = client.query(
//      """
//        |match (n:NucleotideSeq) where n.accn is not null return n limit 10
//        |""".stripMargin)
//    result
//      .map(_.get("n").get).map(DataConversion.deLynxValue(_))
//      .foreach(logger.info(_))

//    driverTest(2,
//      """
//        |match (n:PubMed) where n.title contains 'reserpine'  return count(n)
//        |""".stripMargin,"平均耗时") //3983ms

//    all db.index.fulltext.createNodeIndex('PubMed','title')

    val iter = client.query(
      """
        |call db.index.fulltext.queryNodes('Message','content','see',20)
        |""".stripMargin)
    iter.foreach(println(_))
//    while (iter.hasNext) {
//      val map = iter.next().map(kv => (kv._1, DataConversion.deLynxValue(kv._2)))
//      logger.info(map.toList.mkString("|"))
//    }

//    val session = driver.session()
//    val javaMap: java.util.Map[String, Object] = new java.util.HashMap[String, Object]()
//    javaMap.put("personId", java.lang.Long.valueOf("19791212798924"))
//    val result = session.run(
//      """
//        |MATCH (:Person {id: 19791212798924})<-[:HAS_CREATOR]-(message)
//        |WITH
//        | message,
//        | message.id AS messageId,
//        | message.creationDate AS messageCreationDate
//        |ORDER BY messageCreationDate DESC, messageId ASC
//        |LIMIT 10
//        |MATCH (message)-[:REPLY_OF*0..]->(post:Post),
//        |      (post)-[:HAS_CREATOR]->(person)
//        |RETURN
//        | messageId,
//        | coalesce(message.imageFile,message.content) AS messageContent,
//        | messageCreationDate,
//        | post.id AS postId,
//        | person.id AS personId,
//        | person.firstName AS personFirstName,
//        | person.lastName AS personLastName
//        |ORDER BY messageCreationDate DESC, messageId ASC
//        |""".stripMargin,javaMap)
//    while (result.hasNext) {
//      val record = result.next()
//      val list = record.keys().asScala.map(key => (key, record.get(key).toString))
//      logger.info(list.mkString("|"))
//    }
//    session.close()
      client.shutdown()
  }

  val queryArray = Array(
    """
      |MATCH (n:Person {id: $personId })-[:IS_LOCATED_IN]->(p:City)
      |RETURN
      |    n.firstName AS firstName,
      |    n.lastName AS lastName,
      |    n.birthday AS birthday,
      |    n.locationIP AS locationIP,
      |    n.browserUsed AS browserUsed,
      |    p.id AS cityId,
      |    n.gender AS gender,
      |    n.creationDate AS creationDate
      |""".stripMargin
    ,
    """
      |MATCH (:Person {id: $personId})<-[:HAS_CREATOR]-(message)
      |WITH
      | message,
      | message.id AS messageId,
      | message.creationDate AS messageCreationDate
      |ORDER BY messageCreationDate DESC, messageId ASC
      |LIMIT 10
      |MATCH (message)-[:REPLY_OF*0..]->(post:Post),
      |      (post)-[:HAS_CREATOR]->(person)
      |RETURN
      | messageId,
      | coalesce(message.imageFile,message.content) AS messageContent,
      | messageCreationDate,
      | post.id AS postId,
      | person.id AS personId,
      | person.firstName AS personFirstName,
      | person.lastName AS personLastName
      |ORDER BY messageCreationDate DESC, messageId ASC
      |""".stripMargin
    ,
    """
      |MATCH (n:Person {id: $personId })-[r:KNOWS]-(friend)
      |RETURN
      |    friend.id AS personId,
      |    friend.firstName AS firstName,
      |    friend.lastName AS lastName,
      |    r.creationDate AS friendshipCreationDate
      |ORDER BY
      |    friendshipCreationDate DESC,
      |    toInteger(personId) ASC
      |""".stripMargin
    ,
    """
      |MATCH (m:Message {id:  $messageId })
      |RETURN
      |    m.creationDate as messageCreationDate,
      |    coalesce(m.content, m.imageFile) as messageContent
      |""".stripMargin
    ,
    """
      |MATCH (m:Message {id:  $messageId })-[:HAS_CREATOR]->(p:Person)
      |RETURN
      |    p.id AS personId,
      |    p.firstName AS firstName,
      |    p.lastName AS lastName
      |""".stripMargin
    ,
    """
      |MATCH (m:Message {id: $messageId })-[:REPLY_OF*0..]->(p:Post)<-[:CONTAINER_OF]-(f:Forum)-[:HAS_MODERATOR]->(mod:Person)
      |RETURN
      |    f.id AS forumId,
      |    f.title AS forumTitle,
      |    mod.id AS moderatorId,
      |    mod.firstName AS moderatorFirstName,
      |    mod.lastName AS moderatorLastName
      |""".stripMargin
    ,
    """
      |MATCH (m:Message{id: $messageId})<-[:replyOf]-(c:comment)-[:hasCreator]->(p:person)
      |RETURN
      |    c.id AS commentId,
      |    c.content AS commentContent,
      |    c.creationDate AS commentCreationDate,
      |    p.id AS replyAuthorId,
      |    p.firstName AS replyAuthorFirstName,
      |    p.lastName AS replyAuthorLastName
      |""".stripMargin
    ,
    """
      |MATCH (m:Message{id:$messageId})-[:hasCreator]->(a:person)-[r:knows]-(p)
      |RETURN
      |    m.id AS postId,
      |    m.language as postLanguage,
      |    p.id AS replyAuthorId,
      |    p.firstName AS replyAuthorFirstName,
      |    p.lastName AS replyAuthorLastName
      |""".stripMargin
    ,
    """
      |MATCH (m:Message{id:$messageId})-[:REPLY_OF*3]->(e:Message)
      |RETURN count(e)
      |""".stripMargin
  )

  @Test
  def singleCypherTest(): Unit ={
    val count = 10
    val session = driver.session()

    val paramMessageId4 = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_message_id.txt", 285, 10)
    val arrayTime8: Array[Long] = paramMessageId4.map(messageId => {
      TimeUtil.timingT("", {
        val javaMap: java.util.Map[String, Object] = new java.util.HashMap[String, Object]()
        javaMap.put("messageId", java.lang.Long.valueOf(messageId))
        val result = session.run(queryArray(8), javaMap)
        while (result.hasNext) {
          val record = result.next()
          val list = record.keys().asScala.map(key => (key, record.get(key).toString))
          logger.info(list.mkString("|"))
        }
      })
    })

    val arrayTimes4: Array[Long] = paramMessageId4.map(messageId => {
      TimeUtil.timingT("", {
        val client =  new PandaDBDriver(TestClient.testConnectionHost, TestClient.testConnectionPort)
        val iter = client.query(queryArray(8), Map("messageId" -> messageId.toLong))
        while (iter.hasNext) {
          val map = iter.next().map(kv => (kv._1, DataConversion.deLynxValue(kv._2)))
          logger.info(map.toList.mkString("|"))
        }
        client.shutdown()
      })
    })

    printTestResult("neo4j", count, arrayTime8)
    printTestResult("pandadb", count, arrayTimes4)
    session.close()
  }

  @Test
  def noe4jLDBCShortTest(): Unit ={
    val count = 25

    val paramsPersonId = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_person_id.txt", 75, 25)
    val arrayTime1: Array[Long] = paramsPersonId.map(personId => {
      TimeUtil.timingT("", {
        val javaMap: java.util.Map[String, Object] = new java.util.HashMap[String, Object]()
        javaMap.put("personId", java.lang.Long.valueOf(personId))
        val session = driver.session()
        val result = session.run(queryArray(0), javaMap)
        while (result.hasNext) {
          val record = result.next()
          val list = record.keys().asScala.map(key=>(key,record.get(key).toString))
          logger.info(list.mkString("|"))
        }
        session.close()
      })
    })

    val paramsPersonId1 = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_person_id.txt", 100, 25)
    val arrayTime2: Array[Long] = paramsPersonId1.map(personId => {
      TimeUtil.timingT("", {
        val javaMap: java.util.Map[String, Object] = new java.util.HashMap[String, Object]()
        javaMap.put("personId", java.lang.Long.valueOf(personId))
        val session = driver.session()
        val result = session.run(queryArray(1), javaMap)
        while (result.hasNext) {
          val record = result.next()
          val list = record.keys().asScala.map(key => (key, record.get(key).toString))
          logger.info(list.mkString("|"))
        }
        session.close()
      })
    })

    val paramsPersonId2 = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_person_id.txt", 125, 25)
    val arrayTime3: Array[Long] = paramsPersonId2.map(personId => {
      TimeUtil.timingT("", {
        val javaMap: java.util.Map[String, Object] = new java.util.HashMap[String, Object]()
        javaMap.put("personId", java.lang.Long.valueOf(personId))
        val session = driver.session()
        val result = session.run(queryArray(2), javaMap)
        while (result.hasNext) {
          val record = result.next()
          val list = record.keys().asScala.map(key => (key, record.get(key).toString))
          logger.info(list.mkString("|"))
        }
        session.close()
      })
    })

    val paramMessageId = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_message_id.txt", 100, 25)
    val arrayTime4: Array[Long] = paramMessageId.map(messageId => {
      TimeUtil.timingT("", {
        val javaMap: java.util.Map[String, Object] = new java.util.HashMap[String, Object]()
        javaMap.put("messageId", java.lang.Long.valueOf(messageId))
        val session = driver.session()
        val result = session.run(queryArray(3), javaMap)
        while (result.hasNext) {
          val record = result.next()
          val list = record.keys().asScala.map(key => (key, record.get(key).toString))
          logger.info(list.mkString("|"))
        }
        session.close()
      })
    })

    val paramMessageId1 = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_message_id.txt", 125, 25)
    val arrayTime5: Array[Long] = paramMessageId1.map(messageId => {
      TimeUtil.timingT("", {
        val javaMap: java.util.Map[String, Object] = new java.util.HashMap[String, Object]()
        javaMap.put("messageId", java.lang.Long.valueOf(messageId))
        val session = driver.session()
        val result = session.run(queryArray(4), javaMap)
        while (result.hasNext) {
          val record = result.next()
          val list = record.keys().asScala.map(key => (key, record.get(key).toString))
          logger.info(list.mkString("|"))
        }
        session.close()
      })
    })

    val paramMessageId2 = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_message_id.txt", 150, 25)
    val arrayTime6: Array[Long] = paramMessageId2.map(messageId => {
      TimeUtil.timingT("", {
        val javaMap: java.util.Map[String, Object] = new java.util.HashMap[String, Object]()
        javaMap.put("messageId", java.lang.Long.valueOf(messageId))
        val session = driver.session()
        val result = session.run(queryArray(5), javaMap)
        while (result.hasNext) {
          val record = result.next()
          val list = record.keys().asScala.map(key => (key, record.get(key).toString))
          logger.info(list.mkString("|"))
        }
        session.close()
      })
    })

    val paramMessageId3 = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_message_id.txt", 175, 25)
    val arrayTime7: Array[Long] = paramMessageId3.map(messageId => {
      TimeUtil.timingT("", {
        val javaMap: java.util.Map[String, Object] = new java.util.HashMap[String, Object]()
        javaMap.put("messageId", java.lang.Long.valueOf(messageId))
        val session = driver.session()
        val result = session.run(queryArray(6), javaMap)
        while (result.hasNext) {
          val record = result.next()
          val list = record.keys().asScala.map(key => (key, record.get(key).toString))
          logger.info(list.mkString("|"))
        }
        session.close()
      })
    })

    val paramMessageId4 = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_message_id.txt", 200, 25)
    val arrayTime8: Array[Long] = paramMessageId4.map(messageId => {
      TimeUtil.timingT("", {
        val javaMap: java.util.Map[String, Object] = new java.util.HashMap[String, Object]()
        javaMap.put("messageId", java.lang.Long.valueOf(messageId))
        val session = driver.session()
        val result = session.run(queryArray(7), javaMap)
        while (result.hasNext) {
          val record = result.next()
          val list = record.keys().asScala.map(key => (key, record.get(key).toString))
          logger.info(list.mkString("|"))
        }
        session.close()
      })
    })

    printTestResult("ldbcshort1", count, arrayTime1)
    printTestResult("ldbcshort2", count, arrayTime2)
    printTestResult("ldbcshort3", count, arrayTime3)
    printTestResult("ldbcshort4", count, arrayTime4)
    printTestResult("ldbcshort5", count, arrayTime5)
    printTestResult("ldbcshort6", count, arrayTime6)
    printTestResult("ldbcshort7", count, arrayTime7)
    printTestResult("ldbcshort8", count, arrayTime8)
  }
  @Test
  def pandadbLDBCShortTest(): Unit ={
    val count = 25

    val paramsPersonId = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_person_id.txt",75,25)
    val arrayTime1:Array[Long] = paramsPersonId.map(personId=>{
      TimeUtil.timingT("",{
        val client =  new PandaDBDriver(TestClient.testConnectionHost, TestClient.testConnectionPort)
        val iter = client.query(queryArray(0), Map("personId" -> personId.toLong))
        while (iter.hasNext) {
          val map = iter.next().map(kv => (kv._1, DataConversion.deLynxValue(kv._2)))
          logger.info(map.toList.mkString("|"))
        }
        client.shutdown()
      })
    })


    val paramsPersonId1 = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_person_id.txt", 100, 25)
    val arrayTime2: Array[Long] = paramsPersonId1.map(personId => {
      TimeUtil.timingT("", {
        val client =  new PandaDBDriver(TestClient.testConnectionHost, TestClient.testConnectionPort)
        val iter = client.query(queryArray(1), Map("personId" -> personId.toLong))
        while (iter.hasNext) {
          val map = iter.next().map(kv => (kv._1, DataConversion.deLynxValue(kv._2)))
          logger.info(map.toList.mkString("|"))
        }
        client.shutdown()
      })
    })


    val paramsPersonId2 = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_person_id.txt", 125, 25)
    val arrayTime3: Array[Long] = paramsPersonId2.map(personId => {
      TimeUtil.timingT("", {
        val client =  new PandaDBDriver(TestClient.testConnectionHost, TestClient.testConnectionPort)
        val iter = client.query(queryArray(2), Map("personId" -> personId.toLong))
        while (iter.hasNext) {
          val map = iter.next().map(kv => (kv._1, DataConversion.deLynxValue(kv._2)))
          logger.info(map.toList.mkString("|"))
        }
        client.shutdown()
      })
    })


    val paramsMessageId = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_message_id.txt",100,25 )
    val arrayTimes4: Array[Long] = paramsMessageId.map(messageId=>{
      TimeUtil.timingT("", {
        val client =  new PandaDBDriver(TestClient.testConnectionHost, TestClient.testConnectionPort)
        val iter = client.query(queryArray(3), Map("messageId" -> messageId.toLong))
        while (iter.hasNext) {
          val map = iter.next().map(kv => (kv._1, DataConversion.deLynxValue(kv._2)))
          logger.info(map.toList.mkString("|"))
        }
        client.shutdown()
      })
    })


    val paramsMessageId1 = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_message_id.txt", 125, 25)
    val arrayTimes5: Array[Long] = paramsMessageId1.map(messageId => {
      TimeUtil.timingT("", {
        val client =  new PandaDBDriver(TestClient.testConnectionHost, TestClient.testConnectionPort)
        val iter = client.query(queryArray(4), Map("messageId" -> messageId.toLong))
        while (iter.hasNext) {
          val map = iter.next().map(kv => (kv._1, DataConversion.deLynxValue(kv._2)))
          logger.info(map.toList.mkString("|"))
        }
        client.shutdown()
      })
    })


    val paramsMessageId2 = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_message_id.txt", 150, 25)
    val arrayTimes6: Array[Long] = paramsMessageId2.map(messageId => {
      TimeUtil.timingT("", {
        val client =  new PandaDBDriver(TestClient.testConnectionHost, TestClient.testConnectionPort)
        val iter = client.query(queryArray(5), Map("messageId" -> messageId.toLong))
        while (iter.hasNext) {
          val map = iter.next().map(kv => (kv._1, DataConversion.deLynxValue(kv._2)))
          logger.info(map.toList.mkString("|"))
        }
        client.shutdown()
      })
    })


    val paramsMessageId3 = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_message_id.txt", 175, 25)
    val arrayTimes7: Array[Long] = paramsMessageId3.map(messageId => {
      TimeUtil.timingT("", {
        val client =  new PandaDBDriver(TestClient.testConnectionHost, TestClient.testConnectionPort)
        val iter = client.query(queryArray(6), Map("messageId" -> messageId.toLong))
        while (iter.hasNext) {
          val map = iter.next().map(kv => (kv._1, DataConversion.deLynxValue(kv._2)))
          logger.info(map.toList.mkString("|"))
        }
        client.shutdown()
      })
    })

    val paramsMessageId4 = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_message_id.txt", 200, 25)
    val arrayTimes8: Array[Long] = paramsMessageId4.map(messageId => {
      TimeUtil.timingT("", {
        val client =  new PandaDBDriver(TestClient.testConnectionHost, TestClient.testConnectionPort)
        val iter = client.query(queryArray(7), Map("messageId" -> messageId.toLong))
        while (iter.hasNext) {
          val map = iter.next().map(kv => (kv._1, DataConversion.deLynxValue(kv._2)))
          logger.info(map.toList.mkString("|"))
        }
        client.shutdown()
      })
    })
    printTestResult("ldbcshort1",count,arrayTime1)
    printTestResult("ldbcshort2", count, arrayTime2)
    printTestResult("ldbcshort3", count, arrayTime3)
    printTestResult("ldbcshort4", count, arrayTimes4)
    printTestResult("ldbcshort5", count, arrayTimes5)
    printTestResult("ldbcshort6", count, arrayTimes6)
    printTestResult("ldbcshort7", count, arrayTimes7)
    printTestResult("ldbcshort8", count, arrayTimes8)
  }

  def loadParams(path:String, index:Int=0, count: Int): Array[String] ={
    //TODO File length
    val fileSource = Source.fromFile(path)
    var counter: Int = 0
    val arr = new ArrayBuffer[String]()
    try{
      for(line <- fileSource.getLines()){
        counter+=1
        if(counter>=index&&counter<(index+count)){
          arr.append(line)
        }
      }
    }finally {
      fileSource.close()
    }
    arr.toArray[String]
  }

  def calculatePercentile(longs: Array[Long], double:Double): Long ={
    longs((longs.length*double).toInt)
  }

  def printTestResult(desc:String, count:Int, longArray:Array[Long]): Unit ={
    Sorting.quickSort(longArray)

    val percentile50th = calculatePercentile(longArray, 0.5)
    val percentile90th = calculatePercentile(longArray, 0.9)
    val percentile95th = calculatePercentile(longArray, 0.95)
    val percentile99th = calculatePercentile(longArray, 0.99)

    val mean = longArray.sum.toDouble / longArray.length
    val max = longArray.max
    val min = longArray.min

    logger.info(
      s"""
        |------------------------------------------------------------------------------
        |    ${desc}
        |        Units:              MILLISECONDS
        |        Count:              $count
        |        Min:                $min
        |        Max:                $max
        |        Mean:               $mean
        |        50th Percentile:    $percentile50th
        |        90th Percentile:    $percentile90th
        |        95th Percentile:    $percentile95th
        |        99th Percentile:    $percentile99th
        |------------------------------------------------------------------------------
        |""".stripMargin)
  }

}

