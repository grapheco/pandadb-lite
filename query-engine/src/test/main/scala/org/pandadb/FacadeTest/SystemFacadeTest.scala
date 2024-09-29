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
  def saveAndGetDataTest(): Unit ={
    SystemFacadeTest.facade.saveKeyValue("cpu_util", 0.9)
    val data = SystemFacadeTest.facade.getKeyValue("cpu_util").get.asInstanceOf[Double]
    assert(0.9 == data)
  }

  @Test
  def saveAndGetTimeSerialDataTest(): Unit ={
    val endTime = java.time.Instant.now()
    val instant0 = endTime.minus(java.time.Duration.ofSeconds(10))
    val instant1 = endTime.minus(java.time.Duration.ofSeconds(9))
    val instant2 = endTime.minus(java.time.Duration.ofSeconds(8))
    SystemFacadeTest.facade.saveTimeSerialData("cpu_util", Array((instant0, 0.9), (instant1, 0.8), (instant2, 0.7)))
    val data = SystemFacadeTest.facade.getTimeSerialData("cpu_util", instant0, endTime)
    assert(data.length == 3)
    assert(instant1.toEpochMilli == data(1)._1.toEpochMilli)
    assert(instant2.toEpochMilli == data(2)._1.toEpochMilli)
  }
}