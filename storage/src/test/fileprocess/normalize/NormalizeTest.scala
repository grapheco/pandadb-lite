package fileprocess.normalize

import org.grapheco.cypherplusbio.fileprocess.{FileNormalize, FileProcess}
import org.junit.Test

import scala.io.Source

/**
 * @author cai584770
 * @date 2024/2/26 15:51
 * @Version
 */
class NormalizeTest {

  // 单行信息 多行序列
  val filePath1 = "D:/GithubRepository/pandadb-lite/storage/src/test/fileprocess/inputdata/file01.txt"
  // 单行信息 多行序列 X 4
  val filePath2 = "D:/GithubRepository/pandadb-lite/storage/src/test/fileprocess/inputdata/file02.txt"
  // 单行信息 单行序列
  val filePath3 = "D:/GithubRepository/pandadb-lite/storage/src/test/fileprocess/inputdata/file03.txt"
  // 单行信息 单行序列 X 4
  val filePath4 = "D:/GithubRepository/pandadb-lite/storage/src/test/fileprocess/inputdata/file04.txt"

  val filePath5 = "F:\\Gene Data\\压缩文件/GCA_001712695.1_KOREF1.0_genomic.fna"

  val koref1 = "F:\\Gene Data\\压缩文件/KOREF1.0"

  val huref = "F:\\Gene Data\\压缩文件\\HuRef\\HuRef_genomic.fna"

  val tempInF = "F:\\Gene Data\\压缩文件\\temp"

  val tempFolder = "D:/GithubRepository/pandadb-lite/storage/src/test/fileprocess/inputdata/temp"

  @Test
  def test01():Unit={
    val result: Unit = FileProcess.processFile(filePath5,koref1)
    println(result)
    println("_-----------")

  }

  @Test
  def test02(): Unit = {
    val source = Source.fromFile(huref)

    try {
      for (line <- source.getLines()) {
        if (line.trim.startsWith(">")) {
          println(line)
        }
      }
    } catch {
      case e: Exception =>
        println(s"Error reading file: $e")
    } finally {
      source.close()
    }

  }

  @Test
  def test03():Unit = {
    FileProcess.processFile(huref, tempInF)
  }

  @Test
  def test04(): Unit = {
    FileProcess.processFile(filePath1)
  }



  def printLinesStartingWithGreaterThan(input: String): Unit = {
    val lines = input.split("\n")

    for (line <- lines) {
      if (line.trim.startsWith(">")) {
        println(line)
      }
    }
  }

}
