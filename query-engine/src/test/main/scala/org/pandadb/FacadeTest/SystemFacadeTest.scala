package org.pandadb.FacadeTest

import org.apache.commons.codec.binary.Base64.encodeBase64String
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.test.TestUtils
import org.grapheco.pandadb.util.Logging
import org.junit.{After, AfterClass, BeforeClass, Test}
import org.pandadb.FacadeTest.SystemFacadeTest.facade

import java.io.File
object SystemFacadeTest{

  val confPath: String = s"${TestUtils.getModuleRootPath}/src/test/main/resources/pandadb.conf"
  val dbPath: String = s"${TestUtils.getModuleRootPath}/testBase"

  PandaInstanceContext.initialize(confPath, dbPath)

  val facade = org.grapheco.pandadb.facade.SystemFacade

//  @BeforeClass
//  def onStart(): Unit = {
//    TestUtils.checkAndDeleteFolder(dbPath)
//  }
//
//  @AfterClass
//  def after(): Unit = {
//    val dbFile: File = new File(dbPath)
//    if(dbFile.exists()) TestUtils.checkAndDeleteFolder(dbPath)
//  }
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
  def backupSystemDbTest(): Unit = {
    facade.backup("system")
    val bcnt = facade.listBackups("system").size
    assert(bcnt == 1)
    facade.backup("system")
    assert(facade.listBackups("system").size == 2)
    facade.backup("system", keepBackupsCount = 1)
    assert(facade.listBackups("system").size == 1)
    val version = facade.listBackups("system").head._1
    facade.restore("system", version = version)
    facade.addDB("test")
    facade.backup("system", keepBackupsCount = 2)//TODO Buggy
    assert(facade.listBackups("system").size == 2)
  }

  @Test
  def backupUserDbTest(): Unit = {
    val db = facade.getUserActiveDb("panda")
    facade.backup("default")
    db.executeQuery(s"Create (test: node {name: 'test'})")
    db.executeQuery(s"Match (test: node {name: 'test'}) return count(test)", result => result.show())
    val version = facade.listBackups("default").head._1
    facade.restore("default", version = version)
    val db2 = facade.getUserActiveDb("panda")
    db2.executeQuery(s"Match (test: node {name: 'test'}) return count(test)", result => result.show())
  }
}