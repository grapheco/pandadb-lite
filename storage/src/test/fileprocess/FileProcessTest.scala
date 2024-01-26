
import org.grapheco.cypherplusbio.fileprocess.FileProcess
import org.junit.Test

/**
 * @author cai584770
 * @date 2024/1/10 16:44
 * @Version
 */
class FileProcessTest {

  val filePath1 = "D:\\GithubRepository\\pandadb-lite\\storage\\src\\test\\fileprocessdata\\type01.fa"
  val filePath2 = "D:\\GithubRepository\\pandadb-lite\\storage\\src\\test\\fileprocessdata\\type02.fa"
  val filePath3 = "D:\\GithubRepository\\pandadb-lite\\storage\\src\\test\\fileprocessdata\\type03.fa"
  val filePath4 = "D:\\GithubRepository\\pandadb-lite\\storage\\src\\test\\fileprocessdata\\type04.fa"

  @Test // test file divide
  def test01: Unit ={

    val files = new FileProcess(filePath4).divide

  }

}
