import org.grapheco.pandadb.client.{DataConversion, PandaDBDriver}
import org.grapheco.pandadb.util.{Logging, TimeUtil}
import org.junit.{AfterClass, BeforeClass, Test}
import org.neo4j.driver.{AuthTokens, Driver, GraphDatabase}

import scala.util.Sorting
import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer
import scala.io.Source
import TestClient.driver
import org.grapheco.lynx.types.time.{LynxDate, LynxDateTime}

import java.time.{LocalDate, ZonedDateTime}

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
  def m1(): Unit ={

    val client = new PandaDBDriver(TestClient.testConnectionHost, TestClient.testConnectionPort)
    val date1 = LocalDate.now()
    val dateTime1 = ZonedDateTime.now()
//    create(n:brotherTime1) set n.name='LiGang',n.d = $d1,n.age = $d2
//    match(n:brotherTime2) return n limit 10
    val result = client.query(
      """
        |match(n:brotherTime2) return n limit 10
        |""".stripMargin, Map("d1"->date1,"d2"->dateTime1))
    result.map(x => x.get("n"))
      .map(x => DataConversion.deLynxValue(x.get))
      .foreach(println)
    client.shutdown()
  }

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
        |create index on :Tag(name)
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
      |    n.ldbc_1000_post_creationDate.txt AS ldbc_1000_post_creationDate.txt
      |""".stripMargin
    ,
    """
      |MATCH (:Person {id: $personId})<-[:HAS_CREATOR]-(message)
      |WITH
      | message,
      | message.id AS messageId,
      | message.ldbc_1000_post_creationDate.txt AS messageCreationDate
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
      |    r.ldbc_1000_post_creationDate.txt AS friendshipCreationDate
      |ORDER BY
      |    friendshipCreationDate DESC,
      |    toInteger(personId) ASC
      |""".stripMargin
    ,
    """
      |MATCH (m:Message {id:  $messageId })
      |RETURN
      |    m.ldbc_1000_post_creationDate.txt as messageCreationDate,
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
      |    c.ldbc_1000_post_creationDate.txt AS commentCreationDate,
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

  val relations = Array(
    """
      |match (p:Person{id:$personId})-[r:KNOWS*2]->(e) return count(e)
      |""".stripMargin,
    """
      |match (p:Person{id:$personId})-[r:KNOWS*3]->(e) return count(e)
      |""".stripMargin,
    """
      |match (p:Person{id:$personId})-[r:KNOWS*1..2]->(e:Person{firstName:$firstName}) return count(r)
      |""".stripMargin,
    """
      |match (p:Person{id:$personId})-[r:KNOWS*3..4]->(e:Person{firstName:$firstName}) return count(r)
      |""".stripMargin

  )
  val ldbcComplexes = Array(
    """
      |MATCH (countryX:Country {name: $countryXName }),
      |      (countryY:Country {name: $countryYName }),
      |      (person:Person {id: $personId })
      |WITH person, countryX, countryY
      |LIMIT 1
      |MATCH (city:City)-[:IS_PART_OF]->(country:Country)
      |WHERE country IN [countryX, countryY]
      |WITH person, countryX, countryY, collect(city) AS cities
      |MATCH (person)-[:KNOWS*1..2]-(friend)-[:IS_LOCATED_IN]->(city)
      |WHERE NOT person=friend AND NOT city IN cities
      |WITH DISTINCT friend, countryX, countryY
      |MATCH (friend)<-[:HAS_CREATOR]-(message),
      |      (message)-[:IS_LOCATED_IN]->(country)
      |WHERE $endDate > message.creationDate >= $startDate AND
      |      country IN [countryX, countryY]
      |WITH friend,
      |     CASE WHEN country=countryX THEN 1 ELSE 0 END AS messageX,
      |     CASE WHEN country=countryY THEN 1 ELSE 0 END AS messageY
      |WITH friend, sum(messageX) AS xCount, sum(messageY) AS yCount
      |WHERE xCount>0 AND yCount>0
      |RETURN friend.id AS friendId,
      |       friend.firstName AS friendFirstName,
      |       friend.lastName AS friendLastName,
      |       xCount,
      |       yCount,
      |       xCount + yCount AS xyCount
      |ORDER BY xyCount DESC, friendId ASC
      |LIMIT 20
      |""".stripMargin,
    """
      |MATCH (person:Person {id: $personId })-[:KNOWS]-(friend:Person),
      |      (friend)<-[:HAS_CREATOR]-(post:Post)-[:HAS_TAG]->(tag)
      |WITH DISTINCT tag, post
      |WITH tag,
      |     CASE
      |       WHEN $startDate <= post.creationDate < $endDate THEN 1
      |       ELSE 0
      |     END AS valid,
      |     CASE
      |       WHEN post.creationDate < $startDate THEN 1
      |       ELSE 0
      |     END AS inValid
      |WITH tag, sum(valid) AS postCount, sum(inValid) AS inValidPostCount
      |WHERE postCount>0 AND inValidPostCount=0
      |RETURN tag.name AS tagName, postCount
      |ORDER BY postCount DESC, tagName ASC
      |LIMIT 10
      |""".stripMargin,
    """
      |MATCH (:Person {id:$personId})-[:KNOWS]-(friend:Person)<-[:HAS_CREATOR]-(message:Message)
      |  RETURN count(message)
      |""".stripMargin)

  @Test
  def relationNeoe4jTest(): Unit ={
    val count = 10
//    val paramsPersonId1 = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_person_id.txt", 200, 10)
//    val arrayTime1 = paramsPersonId1.map(personId => {
//      TimeUtil.timingT("",  {
//        val javaMap: java.util.Map[String, Object] = new java.util.HashMap[String, Object]()
//        javaMap.put("personId", java.lang.Long.valueOf(personId))
//        val session = driver.session()
//        val result = session.run(relations(0), javaMap)
//        while (result.hasNext) {
//          val record = result.next()
//          val list = record.keys().asScala.map(key => (key, record.get(key).toString))
//          logger.info(list.mkString("|"))
//        }
//        session.close()
//      })
//    })
//
//    val paramsPersonId2 = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_person_id.txt", 210, 10)
//    val arrayTime2 = paramsPersonId2.map(personId=>{
//      TimeUtil.timingT("", {
//        val javaMap: java.util.Map[String, Object] = new java.util.HashMap[String, Object]()
//        javaMap.put("personId", java.lang.Long.valueOf(personId))
//        val session = driver.session()
//        val result = session.run(relations(1), javaMap)
//        while (result.hasNext) {
//          val record = result.next()
//          val list = record.keys().asScala.map(key => (key, record.get(key).toString))
//          logger.info(list.mkString("|"))
//        }
//        session.close()
//      })
//    })

//    val paramPersonId3:Array[String] = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_person_id.txt", 220, 10)
//    val paramFirstName3:Array[String] = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_person_firstName.txt", 30, 10)
//    val arrayTime3 = paramPersonId3.zip(paramFirstName3).map(personId=>{
//      TimeUtil.timingT("", {
//        val javaMap: java.util.Map[String, Object] = new java.util.HashMap[String, Object]()
//        javaMap.put("personId", java.lang.Long.valueOf(personId._1))
//        javaMap.put("firstName", personId._2)
//        val session = driver.session()
//        val result = session.run(relations(2), javaMap)
//        while (result.hasNext) {
//          val record = result.next()
//          val list = record.keys().asScala.map(key => (key, record.get(key).toString))
//          logger.info(list.mkString("|"))
//        }
//        session.close()
//      })
//    })
    val paramPersonId4: Array[String] = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_person_id.txt", 250, 10)
    val paramFirstName4: Array[String] = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_person_firstName.txt", 60, 10)
    val arrayTime4 = paramPersonId4.zip(paramFirstName4).map(param=>{
      TimeUtil.timingT("", {
        val javaMap: java.util.Map[String, Object] = new java.util.HashMap[String, Object]()
        javaMap.put("personId", java.lang.Long.valueOf(param._1))
        javaMap.put("firstName", param._2)
        val session = driver.session()
        val result = session.run(relations(3), javaMap)
        while (result.hasNext) {
          val record = result.next()
          val list = record.keys().asScala.map(key => (key, record.get(key).toString))
          logger.info(list.mkString("|"))
        }
        session.close()
      })
    })
//    printTestResult("relation1", count, arrayTime1)
//    printTestResult("relation2", count, arrayTime2)
//    printTestResult("relation3", count, arrayTime3)
    printTestResult("relation4", count, arrayTime4)
  }

  @Test
  def relationPandadbTest(): Unit ={
    val count = 10
//    val paramsPersonId1 = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_person_id.txt", 200, 10)
//    val arrayTime1 = paramsPersonId1.map(param=>{
//      TimeUtil.timingT("", {
//        val client = new PandaDBDriver(TestClient.testConnectionHost, TestClient.testConnectionPort)
//        val iter = client.query(relations(0), Map("personId" -> param.toLong))
//        while (iter.hasNext) {
//          val map = iter.next().map(kv => (kv._1, DataConversion.deLynxValue(kv._2)))
//          logger.info(map.toList.mkString("|"))
//        }
//        client.shutdown()
//      })
//
//    })
//    val paramsPersonId2 = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_person_id.txt", 210, 10)
//    val arrayTime2 = paramsPersonId2.map(param=>{
//      TimeUtil.timingT("", {
//        val client = new PandaDBDriver(TestClient.testConnectionHost, TestClient.testConnectionPort)
//        val iter = client.query(relations(1), Map("personId" -> param.toLong))
//        while (iter.hasNext) {
//          val map = iter.next().map(kv => (kv._1, DataConversion.deLynxValue(kv._2)))
//          logger.info(map.toList.mkString("|"))
//        }
//        client.shutdown()
//      })
//
//    })
//    val paramPersonId3: Array[String] = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_person_id.txt", 220, 10)
//    val paramFirstName3: Array[String] = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_person_firstName.txt", 30, 10)
//    val arrayTime3 = paramPersonId3.zip(paramFirstName3).map(param=>{
//      TimeUtil.timingT("", {
//        val client = new PandaDBDriver(TestClient.testConnectionHost, TestClient.testConnectionPort)
//        val iter = client.query(relations(2), Map("personId" -> param._1.toLong, "firstName" -> param._2))
//        while (iter.hasNext) {
//          val map = iter.next().map(kv => (kv._1, DataConversion.deLynxValue(kv._2)))
//          logger.info(map.toList.mkString("|"))
//        }
//        client.shutdown()
//      })
//
//    })


    val paramPersonId4: Array[String] = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_person_id.txt", 250, 10)
    val paramFirstName4: Array[String] = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_person_firstName.txt", 60, 10)
    val arrayTime4 = paramPersonId4.zip(paramFirstName4).map(param=>{
      TimeUtil.timingT("", {
        val client = new PandaDBDriver(TestClient.testConnectionHost, TestClient.testConnectionPort)
        val iter = client.query(relations(3), Map("personId" -> param._1.toLong, "firstName" -> param._2))
        while (iter.hasNext) {
          val map = iter.next().map(kv => (kv._1, DataConversion.deLynxValue(kv._2)))
          logger.info(map.toList.mkString("|"))
        }
        client.shutdown()
      })
    })
//    printTestResult("relation1", count, arrayTime1)
//    printTestResult("relation2", count, arrayTime2)
//    printTestResult("relation3", count, arrayTime3)
    printTestResult("relation4", count, arrayTime4)
  }

  @Test
  def neo4jLDBCComplexTest(): Unit ={
    val count = 10
    val paramPersonId1: Array[String] = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_person_id.txt", 320, 10)
    val paramCreationDate1 = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_post_creationDate.txt", 10, 10)
    val paramCreationDate2 = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_post_creationDate.txt", 20, 10)
    val paramCountryName1 = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_country_name.txt", 10, 10)
    val paramCountryName2 = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_country_name.txt", 20, 10)
    val arrayTime1 = paramPersonId1.zip(paramCreationDate1).zip(paramCreationDate2)
      .map(x=>(x._1._1,x._1._2,x._2))
      .zip(paramCountryName1).map(x=>(x._1._1,x._1._2,x._1._3,x._2))
      .zip(paramCountryName2).map(x=>(x._1._1,x._1._2,x._1._3,x._1._4,x._2))
      .map(param => {
        TimeUtil.timingT("", {
          val date1 = java.lang.Long.valueOf(param._2)
          val date2 = java.lang.Long.valueOf(param._3)
          val javaMap: java.util.Map[String, Object] = new java.util.HashMap[String, Object]()
          javaMap.put("personId", java.lang.Long.valueOf(param._1))
          javaMap.put("startDate", java.lang.Long.valueOf(Math.min(date1, date2)) )
          javaMap.put("endDate", java.lang.Long.valueOf(Math.min(date1, date2)+1296000000L))
          javaMap.put("maxDate", java.lang.Long.valueOf(Math.max(date2,date1)))
          javaMap.put("countryXName", param._4)
          javaMap.put("countryYName", param._5)
          val session = driver.session()
          logger.info(javaMap)
          val result = session.run(ldbcComplexes(2), javaMap)
          while (result.hasNext) {
            val record = result.next()
            val list = record.keys().asScala.map(key => (key, record.get(key).toString))
            logger.info(list.mkString("|"))
          }
          session.close()
        })
      })
    printTestResult("complex-3", count, arrayTime1)

  }

  @Test
  def singleCypherTest(): Unit ={
    val count = 10
    val paramPersonId4: Array[String] = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_person_id.txt", 320, 10)
    val paramFirstName4: Array[String] = loadParams("/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/tools/client/testSpace/testInput/ldbc_1000_post_creationDate.txt", 30, 10)
    val arrayTime4 = paramPersonId4.zip(paramFirstName4).map(param => {
      TimeUtil.timingT("", {
        val client = new PandaDBDriver(TestClient.testConnectionHost, TestClient.testConnectionPort)
        val iter = client.query(ldbcComplexes(2), Map("personId" -> param._1.toLong, "startDate" -> param._2))
        while (iter.hasNext) {
          val map = iter.next().map(kv => (kv._1, DataConversion.deLynxValue(kv._2)))
          logger.info(map.toList.mkString("|"))
        }
        client.shutdown()
      })
    })

    printTestResult("complex-3", count, arrayTime4)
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

