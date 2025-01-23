package org.grapheco.pandadb.plugin.property

import org.grapheco.lynx.types.{LTAny, LynxType}

object LynxInputStreamType {
  val instance: LynxInputStreamType = new LynxInputStreamType {
    override def parentType: LynxType = LTAny
    override def toString: String = "LynxInputStreamType"
  }
}

sealed abstract class LynxInputStreamType extends LynxType

object LynxBytesType{
  val instance: LynxBytesType = new LynxBytesType {
    override def parentType: LynxType = LTAny

    override def toString: String = "LynxBytes"
  }
}

sealed abstract class LynxBytesType extends LynxType
