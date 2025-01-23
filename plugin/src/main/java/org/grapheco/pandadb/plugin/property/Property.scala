package org.grapheco.pandadb.plugin.property

import org.apache.commons.io.IOUtils
import org.grapheco.pandadb.plugin.typesystem.AnyType
import org.grapheco.lynx.types.{LynxType, LynxValue}

import java.io._

case class LynxInputStream(streamSource: InputStream) extends AnyType{

  override def serialize(): Array[Byte] = offerStream(IOUtils.toByteArray)

  override def value: Any = streamSource

  override def lynxType: LynxType = LynxInputStreamType.instance

  private def offerStream[T](consume: InputStream => T): T = {
    val t = consume(streamSource)
    t
  }
}

case class LynxBytes(bytes: Array[Byte]) extends AnyType{

  override def serialize(): Array[Byte] = bytes

  override def value: Any = bytes

  override def lynxType: LynxType = LynxBytesType.instance
}

