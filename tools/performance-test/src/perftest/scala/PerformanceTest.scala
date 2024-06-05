import org.grapheco.pandadb.ldbc.performance.PerformanceRunner
import org.grapheco.pandadb.util.Logging
import org.junit.Test

import java.io.File

/**
 * @program: PandaDB-Embedded
 * @description:
 * @author: LiamGao
 * @create: 2022-03-25 15:58
 */
class PerformanceTest extends Logging{
  @Test
  def performanceRunner(): Unit ={
    val file = new File("/home/renhao/ldbc0.003/ldbc0.003.db")
    if (file.exists()){
      val runner = new PerformanceRunner(file.getAbsolutePath, true)
      runner.run()
    }
    else logger.info(s"${file.getAbsolutePath} not exist, skip performance test.")
  }
}
