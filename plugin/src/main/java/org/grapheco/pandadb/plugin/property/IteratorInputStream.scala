package org.grapheco.pandadb.plugin.property

import java.io.InputStream

class IteratorInputStream(val iterator: Iterator[Array[Byte]]) extends InputStream {
  private var currentArray: Array[Byte] = Array.emptyByteArray // 当前处理的字节数组
  private var currentIndex: Int = 0 // 当前字节数组的读取位置

  override def read(): Int = {
    // 如果当前字节数组已经读完，尝试从迭代器中获取下一个数组
    while (currentIndex >= currentArray.length && iterator.hasNext) {
      currentArray = iterator.next()
      currentIndex = 0
    }

    // 如果没有更多数据可读，则返回 -1 表示结束
    if (currentIndex >= currentArray.length) {
      -1
    } else {
      // 返回当前字节，并移动索引
      val byte = currentArray(currentIndex) & 0xFF // 转换为无符号字节
      currentIndex += 1
      byte
    }
  }

  override def read(b: Array[Byte], off: Int, len: Int): Int = {
    // 检查参数有效性
    if (b == null) throw new NullPointerException("Target byte array is null")
    if (off < 0 || len < 0 || off + len > b.length)
      throw new IndexOutOfBoundsException("Invalid offset/length")

    var totalRead = 0 // 已经读取的字节数

    // 尝试读取 len 字节
    while (totalRead < len) {
      if (currentIndex >= currentArray.length && iterator.hasNext) {
        currentArray = iterator.next()
        currentIndex = 0
      }

      if (currentIndex >= currentArray.length) {
        // 没有更多数据可读
        if (totalRead == 0) return -1
        return totalRead
      }

      // 计算本次读取的字节数
      val bytesToRead = math.min(len - totalRead, currentArray.length - currentIndex)
      System.arraycopy(currentArray, currentIndex, b, off + totalRead, bytesToRead)
      currentIndex += bytesToRead
      totalRead += bytesToRead
    }

    totalRead
  }
}
