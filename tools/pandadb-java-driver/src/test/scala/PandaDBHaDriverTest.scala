import org.junit.Test
import org.grapheco.pandadb.client.PandaDBHaDriver
import org.grapheco.pandadb.util.ThreadPoolProvider

import java.util.concurrent.TimeUnit

class PandaDBHaDriverTest {

  @Test
  def m1(): Unit = {
    val host = "10.0.82.131;10.0.82.171;10.0.82.184"
    val driver = new PandaDBHaDriver(host, 7600, "panda", "panda")
    val session = driver.session()
    val tx = session.beginTransaction()
    val result = tx.executeQuery(
      """
        |match (n) return n limit 10
        |""".stripMargin)
    result.show()
    tx.commit()
    tx.close()
    driver.close()
  }

  @Test
  def insertData(): Unit = {
    val executors = ThreadPoolProvider.scheduledThreadExecutorService(1,Thread.NORM_PRIORITY)
    val host = "10.0.82.131;10.0.82.171;10.0.82.184"
    val driver = new PandaDBHaDriver(host, 7600, "panda", "panda")
    val session = driver.session()

    var index = 0

    executors.scheduleAtFixedRate(()=>{
      println("开始插入数据")
      val range = (1 to 1000).toList
      val tx = session.beginTransaction()
      range.foreach(id => tx.executeQuery(s"create (n:Person{id:$id})"))
      tx.commit()
      tx.close()
      index += 1
      println(s"插入${1000*index}条数据")
    }, 5000, 5000, TimeUnit.MILLISECONDS)

    // 等待线程池任务完成
    executors.awaitTermination(5, TimeUnit.MINUTES) // 等待 5 分钟后关闭
    executors.shutdown()

    session.close()
    driver.close()
  }

}
