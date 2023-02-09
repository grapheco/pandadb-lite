package org.grapheco.pandadb.test

/**
 * @program: PandaDB-Embedded
 * @description:
 * @author: LiamGao
 * @create: 2022-03-15 16:04
 */
object TestUtils {
  def getModuleRootPath: String = System.getProperty("user.dir").replaceAll("\\\\","/")
}
