package org.pandadb.FacadeTest

import org.apache.commons.io.FileUtils
import org.grapheco.lynx.LynxResult
import org.grapheco.pandadb.GraphDataBaseBuilder
import org.grapheco.pandadb.facade.GraphDatabaseService
import org.grapheco.pandadb.importer.PandaImporter
import org.grapheco.pandadb.serializer.SerializerExtendedDataType
import org.grapheco.pandadb.test.TestUtils
import org.junit.{After, Assert, Before, Test}

import java.io.File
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
        |match (n) return n.fasta_seq limit 10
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
        |match (n:Nucleotide) return n.fasta_seq.information limit 10
        |""".stripMargin, (l: LynxResult)=>{
        l.show()
      })
  }

  @Test
  def createNode(): Unit ={
    db.executeQuery(
      s"""
        |create (n:BioSample{fasta_seq:Blob.fromURL('http://123.57.70.17/wp-content/uploads/2024/06/火箭_rocket-e1719139261401.png')}) return n
        |""".stripMargin)
    db.executeQuery(
      """
        |match (n) return n limit 10
        |""".stripMargin, (l: LynxResult)=>{
        l.show()
      })
  }

  @Test
  def meTest(): Unit = {
    db.executeQuery("return Chem.newMolecule('HH')", l=>l.show())
    db.executeQuery("return Chem.newMolecule('OO')", l=>l.show())
    db.executeQuery(
      """
        |WITH Chem.newMolecule('HH') + Chem.newMolecule('OO') as water
        |      RETURN water, water.atoms
        |""".stripMargin, l=>l.show())
    db.executeQuery("create (n:Che{w:Chem.newMolecule('HH') + Chem.newMolecule('OO')})")
    db.executeQuery("match (n) return n",l=>l.show())
  }

  @After
  def close(): Unit ={
    db.close()
  }

}
