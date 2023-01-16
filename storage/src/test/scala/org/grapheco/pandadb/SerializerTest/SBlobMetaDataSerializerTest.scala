package org.grapheco.pandadb.SerializerTest

import io.netty.buffer.{ByteBuf, ByteBufAllocator}
import org.grapheco.pandadb.serializer.{BaseSerializer, SBlobMetaDataSerializer, SerializerDataType}
import org.junit.{Assert, Test}

class SBlobMetaDataSerializerTest {

  @Test
  def test(): Unit = {
    val sBLOBMetaData: Map[String, (Long,Int)] = Map(
      "prop1-1" -> (0,1024), "prop1-2" -> (1024,1024)
    )
    val bytes0: Array[Byte] = SBlobMetaDataSerializer.encodeSBLOBMetaData(sBLOBMetaData)
    val decodeResult0: Map[String, (Long,Int)] = SBlobMetaDataSerializer.decodeSBLOBMetaData(bytes0.slice(4, bytes0.length))
    Assert.assertEquals(sBLOBMetaData("prop1-1")._1,decodeResult0("prop1-1")._1)
    Assert.assertEquals(sBLOBMetaData("prop1-1")._2,decodeResult0("prop1-1")._2)
    Assert.assertEquals(sBLOBMetaData("prop1-2")._1,decodeResult0("prop1-2")._1)
    Assert.assertEquals(sBLOBMetaData("prop1-2")._2,decodeResult0("prop1-2")._2)
  }
}
