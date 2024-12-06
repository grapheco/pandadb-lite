import org.grapheco.pandadb.client.PandaDBDriver
import org.grapheco.pandadb.util.{Logging, TimeUtil}
import org.neo4j.driver.{AuthTokens, GraphDatabase}

import scala.collection.JavaConverters.asScalaBufferConverter
import scala.collection.mutable.{ArrayBuffer, ListBuffer}
import scala.io.Source
import scala.util.Sorting

/**
 * @Author renhao
 * @Description:
 * @Data 2024/6/27 10:24
 * @Modified By:
 */
object ComplexCypherTest extends Logging{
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
      |    n.creationDate  AS creationDate
      |""".stripMargin
    ,
    """
      |MATCH (:Person {id: $personId})<-[:HAS_CREATOR]-(message)
      |WITH
      | message,
      | message.id AS messageId,
      | message.creationDate  AS messageCreationDate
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
      |    r.creationDate  AS friendshipCreationDate
      |ORDER BY
      |    friendshipCreationDate DESC,
      |    toInteger(personId) ASC
      |""".stripMargin
    ,
    """
      |MATCH (m:Message {id:  $messageId })
      |RETURN
      |    m.creationDate  as messageCreationDate,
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
      |    c.creationDate  AS commentCreationDate,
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
      |match (p:Person{id:$personId})-[r:KNOWS*2..3]->(e:Person{firstName:$firstName}) return count(r)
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

  def main1(args: Array[String]): Unit = {
    val neo4jUrl = "bolt://10.0.82.143:7688"
    val neo4jUser = "neo4j"
    val neo4jPass = "admin"
    val repetitions = 10
    val paramsPath= "/home/renhao/Pandadb0.5.1/ldbc1000/params/"
    val paramsIndex = 100

    val pandaUrl = "10.0.82.143:7600"
    val pandaUser = "panda"
    val pandaPass = "panda"

    val paramsPersonIdRel4: Array[String] = loadParams(paramsPath+"ldbc_1000_person_id.txt", paramsIndex+repetitions*6, repetitions)
    val paramFirstNameRel2: Array[String] = loadParams(paramsPath+"ldbc_1000_person_firstName.txt", paramsIndex+repetitions*1, repetitions)

    val testConnectionPort = pandaUrl.split(":")(1).toInt
    val testConnectionHost = pandaUrl.split(":")(0)
    val client =  new PandaDBDriver(testConnectionHost, testConnectionPort, pandaUser, pandaPass)

    val paramsPersonId1 = loadParams(paramsPath+"ldbc_1000_person_id.txt", paramsIndex+repetitions, repetitions)

    val arrayTimeRel4_pan = paramsPersonIdRel4.zip(paramFirstNameRel2).map(param=>{
      TimeUtil.timingT("", {
        val session = client.session()
        val tx = session.beginTransaction()
        println(Map("personId" -> param._1, "firstName" -> param._2)  )
        val iter = tx.executeQuery(relations(3), Map("personId" -> param._1, "firstName" -> param._2))
        logger.info(iter.asString())
        tx.commit()
        tx.close()
        session.close()
      })
    })

    println(arrayTimeRel4_pan.mkString("|"))

    //    val session = client.session()
    //    val tx = session.beginTransaction()
    //    val result = tx.executeQuery((
    //      """
    //        |match (n) return n.error.get[0]
    //        |""".stripMargin))
    //    val lr = result.cache()
    //    logger.info(result.asString())
    //    result.show()
    //    logger.error(LocalDateTime.now())
    //    tx.commit()
    //    tx.close()
    client.close()
  }
  def main(args: Array[String]): Unit = {
    val neo4jUrl = args(0)
    val neo4jUser =args(1)
    val neo4jPass = args(2)
    val repetitions = args(3).toInt
    val paramsPath= args(4)
    val paramsIndex = args(5).toInt

    val pandaUrl = args(6)
    val pandaUser = args(7)
    val pandaPass = args(8)

    val testConnectionPort = pandaUrl.split(":")(1).toInt
    val testConnectionHost = pandaUrl.split(":")(0)
    val client =  new PandaDBDriver(testConnectionHost, testConnectionPort, pandaUser, pandaPass)

    val driver = GraphDatabase.driver(neo4jUrl, AuthTokens.basic(neo4jUser, neo4jPass))

    val paramsPersonId = loadParams(paramsPath+"ldbc_1000_person_id.txt", paramsIndex, repetitions)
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

    val arrayTime1Pan:Array[Long] = paramsPersonId.map(personId=>{
      TimeUtil.timingT("",{
        val session = client.session()
        val tx = session.beginTransaction()
        val iter = tx.executeQuery(queryArray(0), Map("personId" -> personId))
        logger.info(iter.asString())
        tx.commit()
        tx.close()
        session.close()
      })
    })

    val paramsPersonId1 = loadParams(paramsPath+"ldbc_1000_person_id.txt", paramsIndex+repetitions, repetitions)
    val arrayTime2_neo4j: Array[Long] = paramsPersonId1.map(personId => {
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

    val arrayTime2_pan: Array[Long] = paramsPersonId1.map(personId => {
      TimeUtil.timingT("", {
        val session = client.session()
        val tx = session.beginTransaction()
        val iter = tx.executeQuery(queryArray(1), Map("personId" -> personId))
        logger.info(iter.asString())
        tx.commit()
        tx.close()
        session.close()
      })
    })

    val paramsPersonId2 = loadParams(paramsPath+"ldbc_1000_person_id.txt", paramsIndex+repetitions*2, repetitions)
    val arrayTime3_neo4j: Array[Long] = paramsPersonId2.map(personId => {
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

    val arrayTime3_pan: Array[Long] = paramsPersonId2.map(personId => {
      TimeUtil.timingT("", {
        val session = client.session()
        val tx = session.beginTransaction()
        val iter = tx.executeQuery(queryArray(2), Map("personId" -> personId))
        logger.info(iter.asString())
        tx.commit()
        tx.close()
        session.close()
      })
    })

    val paramMessageId = loadParams(paramsPath+"ldbc_1000_message_id.txt", paramsIndex,repetitions)
    val arrayTime4_neo4j: Array[Long] = paramMessageId.map(messageId => {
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

    val arrayTimes4_pan: Array[Long] = paramMessageId.map(messageId=> {
      TimeUtil.timingT("", {
        val session = client.session()
        val tx = session.beginTransaction()
        val iter = tx.executeQuery(queryArray(3), Map("messageId" -> messageId))
        logger.info(iter.asString())
        tx.commit()
        tx.close()
        session.close()
      })
    })

    val paramMessageId1 = loadParams(paramsPath+"ldbc_1000_message_id.txt", paramsIndex+repetitions, repetitions)
    val arrayTime5_neo4j: Array[Long] = paramMessageId1.map(messageId => {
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

    val arrayTimes5_pan: Array[Long] = paramMessageId1.map(messageId => {
      TimeUtil.timingT("", {
        val session = client.session()
        val tx = session.beginTransaction()
        val iter = tx.executeQuery(queryArray(4), Map("messageId" -> messageId))
        logger.info(iter.asString())
        tx.commit()
        tx.close()
        session.close()
      })
    })

    val paramMessageId2 = loadParams(paramsPath+"ldbc_1000_message_id.txt", paramsIndex+repetitions*2, repetitions)
    val arrayTime6_neo4j: Array[Long] = paramMessageId2.map(messageId => {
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

    val arrayTimes6_pan: Array[Long] = paramMessageId2.map(messageId => {
      TimeUtil.timingT("", {
        val session = client.session()
        val tx = session.beginTransaction()
        val iter = tx.executeQuery(queryArray(5), Map("messageId" -> messageId))
        logger.info(iter.asString())
        tx.commit()
        tx.close()
        session.close()
      })
    })

    val paramsPersonIdRel1 = loadParams(paramsPath+"ldbc_1000_person_id.txt", paramsIndex+repetitions*3, repetitions)
    val arrayTimeRel1_neo4j = paramsPersonIdRel1.map(personId => {
      TimeUtil.timingT("",  {
        val javaMap: java.util.Map[String, Object] = new java.util.HashMap[String, Object]()
        javaMap.put("personId", java.lang.Long.valueOf(personId))
        val session = driver.session()
        val result = session.run(relations(0), javaMap)
        while (result.hasNext) {
          val record = result.next()
          val list = record.keys().asScala.map(key => (key, record.get(key).toString))
          logger.info(list.mkString("|"))
        }
        session.close()
      })
    })

    val arrayTimeRel1_pan = paramsPersonIdRel1.map(param=> {
      TimeUtil.timingT("", {
        val session = client.session()
        val tx = session.beginTransaction()
        val iter = tx.executeQuery(relations(0), Map("personId" -> param))
        logger.info(iter.asString())
        tx.commit()
        tx.close()
        session.close()
      })
    })

    val paramsPersonIdRel2 = loadParams(paramsPath+"ldbc_1000_person_id.txt", paramsIndex+repetitions*4, repetitions)
    val arrayTimeRel2_neo4j = paramsPersonIdRel2.map(personId=>{
      TimeUtil.timingT("", {
        val javaMap: java.util.Map[String, Object] = new java.util.HashMap[String, Object]()
        javaMap.put("personId", java.lang.Long.valueOf(personId))
        val session = driver.session()
        val result = session.run(relations(1), javaMap)
        while (result.hasNext) {
          val record = result.next()
          val list = record.keys().asScala.map(key => (key, record.get(key).toString))
          logger.info(list.mkString("|"))
        }
        session.close()
      })
    })

    val arrayTimeRel2_pan = paramsPersonIdRel2.map(param=>{
      TimeUtil.timingT("", {
        val session = client.session()
        val tx = session.beginTransaction()
        val iter = tx.executeQuery(relations(1), Map("personId" -> param))
        logger.info(iter.asString())
        tx.commit()
        tx.close()
        session.close()
      })
    })

    val paramsPersonIdRel3:Array[String] = loadParams(paramsPath+"ldbc_1000_person_id.txt", paramsIndex+repetitions*5, repetitions)
    val paramFirstNameRel1:Array[String] = loadParams(paramsPath+"ldbc_1000_person_firstName.txt", paramsIndex, repetitions)
    val arrayTimeRel3_neo4j = paramsPersonIdRel3.zip(paramFirstNameRel1).map(personId=>{
      TimeUtil.timingT("", {
        val javaMap: java.util.Map[String, Object] = new java.util.HashMap[String, Object]()
        javaMap.put("personId", java.lang.Long.valueOf(personId._1))
        javaMap.put("firstName", personId._2)
        val session = driver.session()
        val result = session.run(relations(2), javaMap)
        while (result.hasNext) {
          val record = result.next()
          val list = record.keys().asScala.map(key => (key, record.get(key).toString))
          logger.info(list.mkString("|"))
        }
        session.close()
      })
    })
    val arrayTimeRel3_pan = paramsPersonIdRel3.zip(paramFirstNameRel1).map(param=>{
      TimeUtil.timingT("", {
        val session = client.session()
        val tx = session.beginTransaction()
        val iter = tx.executeQuery(relations(2), Map("personId" -> param._1, "firstName" -> param._2))
        logger.info(iter.asString())
        tx.commit()
        tx.close()
        session.close()
      })
    })

    val paramsPersonIdRel4: Array[String] = loadParams(paramsPath+"ldbc_1000_person_id.txt", paramsIndex+repetitions*6, repetitions)
    val paramFirstNameRel2: Array[String] = loadParams(paramsPath+"ldbc_1000_person_firstName.txt", paramsIndex+repetitions*1, repetitions)
    val arrayTimeRel4_neo4j = paramsPersonIdRel4.zip(paramFirstNameRel2).map(param=>{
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

    val arrayTimeRel4_pan = paramsPersonIdRel4.zip(paramFirstNameRel2).map(param=>{
      TimeUtil.timingT("", {
        val session = client.session()
        val tx = session.beginTransaction()
        val iter = tx.executeQuery(relations(3), Map("personId" -> param._1, "firstName" -> param._2))
        logger.info(iter.asString())
        tx.commit()
        tx.close()
        session.close()
      })
    })

    val paramPersonId1_complex: Array[String] = loadParams(paramsPath+"ldbc_1000_person_id.txt", paramsIndex+repetitions*7, repetitions)
    val arrayTimeCom1_neo4j = paramPersonId1_complex
      .map(param => {
        TimeUtil.timingT("", {
          val javaMap: java.util.Map[String, Object] = new java.util.HashMap[String, Object]()
          javaMap.put("personId", java.lang.Long.valueOf(param))
          val session = driver.session()
          val result = session.run(ldbcComplexes(2), javaMap)
          while (result.hasNext) {
            val record = result.next()
            val list = record.keys().asScala.map(key => (key, record.get(key).toString))
            logger.info(list.mkString("|"))
          }
          session.close()
        })
      })
    val arrayTimeCom1_pan = paramPersonId1_complex.map(param => {
      TimeUtil.timingT("", {
        val session = client.session()
        val tx = session.beginTransaction()
        val iter = tx.executeQuery(ldbcComplexes(2), Map("personId" -> param))
        logger.info(iter.asString())
        tx.commit()
        tx.close()
        session.close()
      })
    })

    val list: ListBuffer[Seq[String]] = new ListBuffer[Seq[String]]

    val l1 = printTestResult("neo4j-ldbcshort1", repetitions, arrayTime1)
    val l2 = printTestResult("panda-ldbcshort1", repetitions, arrayTime1Pan)
    val mean1 = twoDigit(l1/l2)
    list.append(Seq("ldbcshort1",l1,l2,mean1).map(_.toString))
    val l3 = printTestResult("ne4j-ldbcshort2", repetitions, arrayTime2_neo4j)
    val l4 = printTestResult("panda-ldbcshort2", repetitions, arrayTime2_pan)
    val mean2 = twoDigit(l3/l4)
    list.append(Seq("ldbcshort2",l3,l4,mean2).map(_.toString))
    val l5 = printTestResult("neo4j-ldbcshort3", repetitions, arrayTime3_neo4j)
    val l6 = printTestResult("panda-ldbcshort3", repetitions, arrayTime3_pan)
    val mean3 = twoDigit(l5/l6)
    list.append(Seq("ldbcshort3",l5,l6,mean3).map(_.toString))
    val l7 = printTestResult("neo4j-ldbcshort4", repetitions, arrayTime4_neo4j)
    val l8 = printTestResult("panda-ldbcshort4", repetitions, arrayTimes4_pan)
    val mean4 = twoDigit(l7/l8)
    list.append(Seq("ldbcshort4",l7,l8,mean4).map(_.toString))
    val l9 = printTestResult("neo4j-ldbcshort5", repetitions, arrayTime5_neo4j)
    val l10 = printTestResult("panda-ldbcshort5", repetitions, arrayTimes5_pan)
    val mean5 = twoDigit(l9/l10)
    list.append(Seq("ldbcshort5",l9,l10,mean5).map(_.toString))
    val l11 = printTestResult("neo4j-ldbcshort6", repetitions, arrayTime6_neo4j)
    val l12 = printTestResult("panda-ldbcshort6", repetitions, arrayTimes6_pan)
    val mean6 = twoDigit(l11/l12)
    list.append(Seq("ldbcshort6",l11,l12,mean6).map(_.toString))

    val rel1 = printTestResult("neo4j-relation1", repetitions, arrayTimeRel1_neo4j)
    val rel2 = printTestResult("panda-relation1", repetitions, arrayTimeRel1_pan)
    val mean7 = twoDigit(rel1/rel2)
    list.append(Seq("relation1",rel1,rel2,mean7).map(_.toString))
    val rel3 = printTestResult("neo4j-relation2", repetitions, arrayTimeRel2_neo4j)
    val rel4 = printTestResult("panda-relation2", repetitions, arrayTimeRel2_pan)
    val mean8 = twoDigit(rel3/rel4)
    list.append(Seq("relation2",rel3,rel4,mean8).map(_.toString))
    val rel5 = printTestResult("neo4j-relation3", repetitions, arrayTimeRel3_neo4j)
    val rel6 = printTestResult("panda-relation3", repetitions, arrayTimeRel3_pan)
    val mean9 = twoDigit(rel5/rel6)
    list.append(Seq("relation3",rel5,rel6,mean9).map(_.toString))
    val rel7 = printTestResult("neo4j-relation4", repetitions, arrayTimeRel4_neo4j)
    val rel8 = printTestResult("panda-relation4", repetitions, arrayTimeRel4_pan)
    val mean10 = twoDigit(rel7/rel8)
    list.append(Seq("relation4",rel7,rel8,mean10).map(_.toString))

    val complex1 = printTestResult("neo4j-complex", repetitions, arrayTimeCom1_neo4j)
    val complex2 = printTestResult("panda-complex", repetitions, arrayTimeCom1_pan)
    val mean11 = twoDigit(complex1/complex2)
    list.append(Seq("complexRelation", complex1,complex2,mean11).map(_.toString))

    val arrayMean = Array(mean1, mean2, mean3, mean4, mean5, mean6, mean7, mean8, mean9, mean10, mean11)
    list.append(Seq("","",""," "+twoDigit(arrayMean.sum/arrayMean.length).toString+" "))
    logger.info("\n"+printTable(Seq("cypher","neo4j","pandadb","加速比"), list))
    client.shutdown()
    driver.close()
  }

  def twoDigit(d: Double): Double = {
    BigDecimal(d).setScale(2, BigDecimal.RoundingMode.HALF_UP).toDouble
  }

  def loadParams(path:String, index:Int, count: Int): Array[String] ={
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

  def printTestResult(desc:String, count:Int, longArray:Array[Long]): Double ={
    Sorting.quickSort(longArray)

    val percentile50th = calculatePercentile(longArray, 0.5)
    val percentile90th = calculatePercentile(longArray, 0.9)
    val percentile95th = calculatePercentile(longArray, 0.95)
    val percentile99th = calculatePercentile(longArray, 0.99)

    val mean = twoDigit(longArray.sum.toDouble / longArray.length)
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
    mean
  }

  import org.apache.commons.lang3.StringUtils
  def printTable(columns: Seq[String], data: Seq[Seq[String]]): String = {
    //    val formattedColumns: Seq[String] = columns.map(format(_, nullString))
    //    val formattedData: Seq[Seq[String]] = data.map(_.map(format(_, nullString)))

    val sb = new StringBuilder
    val numCols = columns.length

    //width>=3
    val colWidths = Array.fill(numCols)(3)

    //width of each column
    for (row ← data :+ columns) {
      for ((cell, i) ← row.zipWithIndex) {
        colWidths(i) = math.max(colWidths(i), cell.length)
      }
    }

    // Create SeparateLine
    colWidths.map("═" * _).addString(sb, "╔", "╤", "╗\n")

    // column names
    columns.zipWithIndex.map {
      case (cell, i) ⇒
        StringUtils.rightPad(cell, colWidths(i))
    }.addString(sb, "║", "│", "║\n")

    colWidths.map("═" * _).addString(sb, "╠", "╪", "╣\n")

    // data
    data.foreach (
      d =>{
        val cellWithIndex: Seq[(String, Int)] = d.zipWithIndex
        (0 to cellWithIndex.length-1).toArray.map(i => {
          val kv = cellWithIndex(i)
          StringUtils.rightPad(kv._1, colWidths(kv._2))
        }).addString(sb, "║", "│", "║\n")
      })

    colWidths.map("═" * _).addString(sb, "╚", "╧", "╝\n")

    sb.toString()
  }
}
