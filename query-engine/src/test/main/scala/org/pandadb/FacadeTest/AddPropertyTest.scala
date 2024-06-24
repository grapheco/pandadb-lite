package org.pandadb.FacadeTest

import org.grapheco.pandadb.importer.PandaImporter
import org.grapheco.pandadb.test.TestUtils
import org.junit.{After, Assert, Before, BeforeClass, Test}

import java.io.File
import org.apache.commons.io.FileUtils
import org.grapheco.lynx.{LynxRecord, LynxResult}
import org.grapheco.pandadb.GraphDataBaseBuilder
import org.grapheco.pandadb.facade.GraphDatabaseService
import org.grapheco.pandadb.serializer.SerializerExtendedDataType

/**
 * @Author: RenHao
 * @Description:
 * @Date: Created at 4/2/24 3:59 PM
 * @Modified By:
 */

class AddPropertyTest {
  val dbPath = s"${TestUtils.getModuleRootPath}/graph.db"
  var db: GraphDatabaseService = _


  @Before
  def onStart(): Unit = {
    val dbFile: File = new File(dbPath)
    if (dbFile.exists()) FileUtils.deleteDirectory(new File(dbPath))
    val cmd =
      s"""
         |panda-admin-import
         |--db-path=${dbPath}
         |--nodes=Nucleotide=${TestUtils.getModuleRootPath}/src/test/main/resources/testData/fastA.csv
         |--delimeter=灬 --array-delimeter=;
         |""".stripMargin

    val import_cmd_args = cmd.split("\\s+")
    PandaImporter.main(import_cmd_args)
    db = GraphDataBaseBuilder.newEmbeddedDatabase(dbPath)
  }

  @Test
  def getNewPropertyData(): Unit ={
    db.executeQuery[Unit](
      """
        |match (n) return n.fasta_seq.informatio limit 10
        |""".stripMargin, (l: LynxResult)=>{
        l.show()
        Assert.assertTrue(l.records().length==3)
      })
  }

//  Query secondary properties
  @Test
  def querySubProperty(): Unit ={
    db.executeQuery(
      """
        |match (n:Nucleotide) return n.fasta_seq->information limit 10
        |""".stripMargin, (l: LynxResult)=>{
        l.show()
      })
  }

  @Test
  def createNode(): Unit ={
    db.executeQuery(
      s"""
        |create (n:BioSample{accn:Blob.fromFile('${TestUtils.getModuleRootPath}/src/test/main/resources/testData/sequence.fasta')}) return n
        |""".stripMargin)
    db.executeQuery(
      """
        |match (n) return n.accn.information limit 10
        |""".stripMargin, (l: LynxResult)=>{
        l.show()
      })
  }

  @After
  def close(): Unit ={
    db.close()
  }

}
