package org.pandadb.FacadeTest

import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.test.TestUtils
import org.grapheco.pandadb.util.Logging
import org.junit.{After, AfterClass, BeforeClass, Test}

import java.io.File

object SystemFacadeTest{

  val dbPath: String = s"${TestUtils.getModuleRootPath}/testBase"
  PandaInstanceContext.setDataPath(Option(dbPath))
  val facade = org.grapheco.pandadb.facade.SystemFacade

//  @BeforeClass
//  def onStart(): Unit = {
//    TestUtils.checkAndDeleteFolder(dbPath)
//  }

  @AfterClass
  def after(): Unit = {
    val dbFile: File = new File(dbPath)
    if(dbFile.exists()) TestUtils.checkAndDeleteFolder(dbPath)
  }
}

class SystemFacadeTest extends Logging{

  @Test
  def getNullDataTest(): Unit ={
    val data = SystemFacadeTest.facade.getKeyValue("test", "none-existed")
    assert(None == data)
  }

  @Test
  def saveAndGetDataTest(): Unit ={
    SystemFacadeTest.facade.saveKeyValue("test", "cpu_util", 0.9)
    val data = SystemFacadeTest.facade.getKeyValue("test", "cpu_util").get.asInstanceOf[Double]
    assert(0.9 == data)
  }

  @Test
  def saveAndGetKVsTest(): Unit ={
    SystemFacadeTest.facade.saveKeyValue("test", "cpu_util", 0.9)
    SystemFacadeTest.facade.saveKeyValue("test", "mem_util", 0.7)
    val data = SystemFacadeTest.facade.getKeyValues("test")
    assert(2 == data.size)
    assert(0.7 == data(1)._2.asInstanceOf[Double])
  }

  @Test
  def saveAndGetTimeSerialDataTest(): Unit ={
    val endTime = java.time.Instant.now()
    val instant0 = endTime.minus(java.time.Duration.ofSeconds(10))
    val instant1 = endTime.minus(java.time.Duration.ofSeconds(9))
    val instant2 = endTime.minus(java.time.Duration.ofSeconds(8))
    SystemFacadeTest.facade.saveTimeSerialData("test", "cpu_util", Array((instant0, 0.9), (instant1, 0.8), (instant2, 0.7)))
    val data = SystemFacadeTest.facade.getTimeSerialData("test", "cpu_util", instant0, endTime)
    assert(data.length == 3)
    assert(instant1.toEpochMilli == data(1)._1.toEpochMilli)
    assert(instant2.toEpochMilli == data(2)._1.toEpochMilli)
  }

  @Test
  def saveAndGetTimeSerialKVsTest(): Unit ={
    val endTime = java.time.Instant.now()
    val instant0 = endTime.minus(java.time.Duration.ofSeconds(10))
    val instant1 = endTime.minus(java.time.Duration.ofSeconds(9))
    val instant2 = endTime.minus(java.time.Duration.ofSeconds(8))
    SystemFacadeTest.facade.saveTimeSerialData("test2", "cpu_util", Array((instant1, 0.8), (instant2, 0.7)))
    SystemFacadeTest.facade.saveTimeSerialData("test2", "mem_util", Array((instant1, 0.4), (instant2, 0.3)))
    val data = SystemFacadeTest.facade.getTimeSerialKeyValues("test2", instant0, endTime)
    assert(data.length == 2)
    assert("cpu_util" == data(0)._1)
    assert(instant2.toEpochMilli == data(1)._2(1)._1.toEpochMilli)
  }

  @Test
  def debug(): Unit = {
    val time = java.time.Instant.parse("2023-10-01T14:30:00Z")
    SystemFacadeTest.facade.saveTimeSerialData("operation_query", "query_1", Array((time, "test")))
    SystemFacadeTest.facade.saveTimeSerialData("operation_query", "query_2", Array((time, "test")))
    SystemFacadeTest.facade.saveTimeSerialData("operation_other", "query_3", Array((time, "test")))
    assert(SystemFacadeTest.facade.getTimeSerialKeyValues("operation_query")(1)._1=="query_2")
    assert(SystemFacadeTest.facade.getTimeSerialKeyValues("operation_other").length ==1)
    assert(SystemFacadeTest.facade.getTimeSerialKeyValues("operation_del").length==0)
  }
}