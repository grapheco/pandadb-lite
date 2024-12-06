package org.grapheco.pandadb.util

import scala.sys.process._
import scala.util.{Try, Success, Failure}

object SystemResourceMonitor {

  // 获取内存使用率
  def getMemoryUsage(): Double = {
    val output = "free -m".!!  // 获取内存使用情况（单位：MB）
    val lines = output.split("\n")

    // 提取第二行的内存信息（总内存，已用，剩余）
    val statsLine = lines(1)
    val stats = statsLine.split("\\s+")

    Try {
      val totalMemory = stats(1).toDouble   // 总内存
      val usedMemory = stats(2).toDouble    // 已用内存
      val memoryUsage = (usedMemory / totalMemory) * 100  // 计算内存使用率
      memoryUsage
    } match {
      case Success(rate) => rate
      case Failure(_) => 0.0
    }
  }

  // 获取磁盘 I/O 使用率
  def getDiskIoUsage(): Double = {
    val output = "iostat -d -x 1 2".!!  // 获取磁盘 I/O 使用情况
    val lines = output.split("\n")

    val statsLine = lines.find(_.contains("sda")).getOrElse("")  // 假设使用 sda 磁盘
    val stats = statsLine.split("\\s+")

    Try {
      val readWriteRate = stats(5).toDouble + stats(6).toDouble  // 读取和写入速率
      readWriteRate
    } match {
      case Success(rate) => rate
      case Failure(_) => 0.0
    }
  }

  // 获取磁盘空间使用率
  def getDiskSpaceUsage(): Double = {
    val output = "df -h".!!  // 获取磁盘空间信息（人类可读格式）
    val lines = output.split("\n")

    // 假设使用 /mnt/sdb 作为磁盘路径
    val statsLine = lines.find(_.contains("/dev/sda1")).getOrElse("")
    val stats = statsLine.split("\\s+")

    Try {
      val usedSpace = parseSpace(stats(2))  // 已用空间（以GB为单位）
      val totalSpace = parseSpace(stats(1))  // 总空间（以GB为单位）
      val spaceUsage = (usedSpace / totalSpace) * 100  // 计算磁盘空间使用率
      spaceUsage
    } match {
      case Success(rate) => rate
      case Failure(_) => 0.0
    }
  }

  // 解析磁盘空间的单位并转换为 MB
  def parseSpace(space: String): Double = {
    val unit = space.replaceAll("[0-9.]", "")  // 提取单位
    val value = space.replaceAll("[^0-9.]", "").toDouble  // 提取数值部分

    unit match {
      case "M" => value          // MB，无需转换
      case "G" => value * 1024  // GB 转换为 MB
      case "T" => value * 1024 * 1024  // TB 转换为 MB
      case "K" => value / 1024  // KB 转换为 MB
      case _ => value  // 默认返回值，无单位时认为是 MB
    }
  }

  // 检查系统资源是否健康（内存、磁盘 I/O 和磁盘空间）
  def checkSystemResources(): Boolean = {
    val memoryUsage = getMemoryUsage()
    println(s"Memory usage: $memoryUsage%")

    val diskIoUsage = getDiskIoUsage()
    println(s"Disk I/O usage: $diskIoUsage%")

    val diskSpaceUsage = getDiskSpaceUsage()
    println(s"Disk space usage: $diskSpaceUsage%")

    // 如果内存、磁盘 I/O 或磁盘空间超过 90%，返回 false
    if (memoryUsage > 90 || diskIoUsage > 90 || diskSpaceUsage > 90) {
      return false
    }

    // 否则返回 true
    true
  }

  def main(args: Array[String]): Unit = {
    val isHealthy = checkSystemResources()
    if (isHealthy) {
      println("System resources are within safe limits.")
    } else {
      println("System resources exceeded safe limits!")
    }
  }
}
