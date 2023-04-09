package org.pandadb.FacadeTest

import org.apache.commons.io.FileUtils
import java.io.File
import org.grapheco.pandadb.GraphDatabaseBuilder
import org.grapheco.pandadb.facade.GraphFacade
import org.junit.{After, Before, Test}
import org.grapheco.pandadb.test.TestUtils

class GraphFacadeNativeFulltextIndexTest {

  val outputRoot: String = s"${TestUtils.getModuleRootPath}/testOutput/NativeFulltextIndexTest"
  var db: GraphFacade = _

  @Before
  def init(): Unit = {
    db = GraphDatabaseBuilder.newEmbeddedDatabase(outputRoot)
    (1 to 6).map { id => {
      db.cypher(
        s"""
          |create (n: Person {name: 'test$id', intro: '$id.person.person', age: ${id}0})
          |""".stripMargin)
      db.cypher(
        s"""
           |create (n: Movie {Title: 'test${id}', intro: '${id}.movie.movie', length: ${id}0})
           |""".stripMargin)
      db.cypher(
        s"""
           |match (n: Person {name: 'test${id}'}), (m: Person {Title: 'test${id}'}) create (n) -[r: Direct]->(m);
           |""".stripMargin)

    }}
  }

  @After
  def close(): Unit = {
    db.close()
    val file: File = new File(s"${outputRoot}")
    if (file.exists()) FileUtils.deleteDirectory(file)
  }

  @Test
  def createAndDeleteTest(): Unit = {
    db.cypher(
      """
        |create index on :person(birthday)
        |""".stripMargin).show()
    //    Assert.assertFalse(nodeStore.allNodes().hasNext)
  }

}
