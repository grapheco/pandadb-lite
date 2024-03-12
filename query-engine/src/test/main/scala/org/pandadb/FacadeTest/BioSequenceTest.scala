package main.scala.org.pandadb.FacadeTest

import org.apache.commons.io.FileUtils
import org.grapheco.cypherplusbio.BioSequence
import org.grapheco.lynx.types.property.{LynxInteger, LynxString}
import org.grapheco.pandadb.GraphDatabaseBuilder
import org.junit.{BeforeClass, Test}
import org.pandadb.FacadeTest.GraphFacadeTest.outputPath

import java.io.File

/**
 * @author cai584770
 * @date 2024/1/17 9:04
 * @Version
 */
object BioSequenceTest {
  val outputPath = s"D:/testOutput"

  @BeforeClass
  def onStart(): Unit = {
    val file = new File(outputPath)
    if(file.exists()) FileUtils.deleteDirectory(file)
  }
}


class BioSequenceTest {
  val db = GraphDatabaseBuilder.newEmbeddedDatabase(outputPath)

  @Test
  def test(): Unit = {
    db.cypher("create (n: Plant {name:'Arabidopsis thaliana', chromosome: 'A'})")
    db.cypher("match (n) return n").show()
  }

  @Test
  def test00(): Unit = {
    db.cypher("create (n: Plant {name:'Arabidopsis thaliana', chromosome: Blob.fromFile('D:/data/pseudo351_chr1.fa')})")
    db.cypher("match (n) return n").show()
  }

  @Test
  def close(): Unit = {
    db.close()
    val file = new File(outputPath)
    if (file.exists()) FileUtils.deleteDirectory(file)
  }

  @Test
  def test10(): Unit = {
    db.cypher("create (n1: Plant {name:'Arabidopsis thaliana 01', chromosome: BioSequence.fromFile('D:/data/pseudo351_chr1.fa')})")
    db.cypher("match (n) return n").show()

  }

  @Test
  def test1(): Unit = {

    db.cypher("create (n1: Plant {name:'Arabidopsis thaliana 01', chromosome: BioSequence.fromFile('D:/data/pseudo351_chr1.fa')})")
    db.cypher("match (n) return n").show()

    db.cypher(
      """
            match (n) where n.name='Arabidopsis thaliana'
            return BioSequence.targetInformation(n.chromosome) as infromation
            """)
    db.cypher("match (n) return n").show()

//    db.cypher("MATCH (n:Plant {name:'Arabidopsis thaliana'}) SET n.AT = n.name REMOVE n.name")
//    db.cypher("match (n) return n").show()

    db.cypher("create (n2: Plant {name:'Arabidopsis thaliana 02', chromosome: BioSequence.fromFile('D:/data/pseudo403_chr1.fa','D:/data/pseudo424_chr1.fa')})")
    db.cypher("match (n) return n").show()


    db.cypher("MATCH (n:Plant {name:'Arabidopsis thaliana 01'}) DELETE n;")
    db.cypher("match (n) return n").show()





  }

  @Test
  def test2():Unit={
    db.cypher("create (n: Plant {name:'Arabidopsis thaliana', chromosome: Blob.fromFile('D:/data/a.txt')})")
    db.cypher("match (n) return n").show()

  }

  @Test
  def test3():Unit={
        val tarPath1 = "D:/GithubRepository/pandadb-lite/storage/src/test/biosequenceInput/pseudo410_chr1.fa"
        val refPath1 = "D:/GithubRepository/pandadb-lite/storage/src/test/biosequenceInput/pseudo424_chr1.fa"
        val bioSequence1 = BioSequence.fromFile(tarPath1)

        println(bioSequence1.toBytes())
        println(BioSequence.fromBytes(bioSequence1.toBytes()))
        println("------")

        val tarPath2 = "D:/GithubRepository/pandadb-lite/storage/src/test/biosequenceInput/pseudo351_chr1.fa"
        val refPath2 = "D:/GithubRepository/pandadb-lite/storage/src/test/biosequenceInput/pseudo403_chr1.fa"
        val bioSequence2 = BioSequence.fromFile(tarPath2)
    println(bioSequence2.toString)



  }

}
