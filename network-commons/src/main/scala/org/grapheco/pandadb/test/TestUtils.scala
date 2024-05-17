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

  def checkAndDeleteFolder(path: String): Unit = {
    val folder = new File(path)
    if (folder.exists()) FileUtils.deleteDirectory(folder)
  }

  def mapsEqual(map1: Map[Int, Array[Byte]], map2: Map[Int, Array[Byte]]): Boolean = {
    if (map1.size != map2.size) return false
    map1.foreach { case (key, value) =>
      if (!map2.contains(key) || !value.sameElements(map2(key))) return false
    }
    true
  }

}
