package org.pandadb.FacadeTest

import org.grapheco.pandadb.importer.PandaImporter
import org.grapheco.pandadb.test.TestUtils
import org.junit.{After, BeforeClass, Test}

import java.io.File
import org.apache.commons.io.FileUtils
import org.grapheco.pandadb.{GraphDataBaseService, GraphDataBaseBuilder}

/**
 * @Author: RenHao
 * @Description:
 * @Date: Created at 4/2/24 3:59 PM
 * @Modified By:
 */
object AddPropertyTest{
  val dbPath = s"${TestUtils.getModuleRootPath}/graph.db"
  var db: GraphDataBaseService = _
  @BeforeClass
  def onStart(): Unit = {
    val dbFile: File = new File(dbPath)
    if (dbFile.exists()) FileUtils.deleteDirectory(new File(dbPath))
    val cmd =
      s"""
         |panda-admin-import
         |--db-path=${dbPath}
         |--nodes=Nucleotide=${TestUtils.getModuleRootPath}/src/main/resources/testData/fastA.csv
         |--delimeter=灬 --array-delimeter=;
         |""".stripMargin
    val import_cmd_args = cmd.split("\\s+")
    PandaImporter.main(import_cmd_args)
    db = GraphDataBaseBuilder.newEmbeddedDatabase(dbPath)
  }
}

class AddPropertyTest {

  @Test
  def getNewPropertyData(): Unit ={
    val result = AddPropertyTest.db.cypherTransactionally(
      """
        |match (n) return n limit 10
        |""".stripMargin)
    result.show()
  }

//  Query secondary properties
  @Test
  def querySubProperty(): Unit ={
    val result = AddPropertyTest.db.cypherTransactionally(
      """
        |match (n:Nucleotide) return n.fasta_seq->information limit 10
        |""".stripMargin)
    result.show()
  }

  @Test
  def createNode(): Unit ={
    AddPropertyTest.db.cypherTransactionally(
      """
        |create (n:BioSample{accn:BioSequence.fromFile('/home/renhao/projects/pandadb_blob/pandadb-lite-100billion_blob_storage_dev/query-engine/src/main/resources/testData/NZ_AAKL01000018.1.fasta')}) return n
        |""".stripMargin)
    AddPropertyTest.db.cypherTransactionally(
      """
        |match (n) return n limit 10
        |""".stripMargin).show()
  }

  @After
  def close(): Unit ={
    AddPropertyTest.db.close()
  }

}
