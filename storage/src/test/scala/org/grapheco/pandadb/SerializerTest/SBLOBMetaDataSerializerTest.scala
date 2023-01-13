package org.grapheco.pandadb.SerializerTest

import io.netty.buffer.{ByteBuf, ByteBufAllocator}
import org.grapheco.pandadb.serializer.{BaseSerializer, SBLOBMetaDataSerializer, SerializerDataType}
import org.junit.{Assert, Test}

class SBLOBMetaDataSerializerTest {

  @Test
  def test(): Unit = {
    val sBLOBMetaData: Map[String, Array[Int]] = Map(
      "prop1-1" -> Array(0,1024), "prop1-2" -> Array(1024,1024)
    )
    val bytes0: Array[Byte] = SBLOBMetaDataSerializer.encodeSBLOBMetaData(sBLOBMetaData)
    val decodeResult0 = SBLOBMetaDataSerializer.decodeSBLOBMetaData(bytes0.slice(4, bytes0.length))
    Assert.assertArrayEquals(sBLOBMetaData("prop1-1"),decodeResult0("prop1-1"))
    Assert.assertArrayEquals(sBLOBMetaData("prop1-2"),decodeResult0("prop1-2"))
  }
}
