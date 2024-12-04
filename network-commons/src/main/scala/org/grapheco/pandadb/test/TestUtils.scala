package org.grapheco.pandadb.test

import java.io.File
import org.apache.commons.io.FileUtils

/**
 * @program: PandaDB-Embedded
 * @description:
 * @author: LiamGao
 * @create: 2022-03-15 16:04
 */
object TestUtils {
  def getModuleRootPath: String = System.getProperty("user.dir").replaceAll("\\\\","/")

  def checkAndDeleteFile(path: String): Unit = {
    val file = new File(path)
    if (file.exists()) {
      if(file.isDirectory) FileUtils.deleteDirectory(file)
      else file.delete()
    }
  }

  def fileIsExists(path: String): Boolean = new File(path: String).exists()

  def mapsEqual(map1: Map[Int, Array[Byte]], map2: Map[Int, Array[Byte]]): Boolean = {
    if (map1.size != map2.size) return false
    map1.foreach { case (key, value) =>
      if (!map2.contains(key) || !value.sameElements(map2(key))) return false
    }
    true
  }

}
