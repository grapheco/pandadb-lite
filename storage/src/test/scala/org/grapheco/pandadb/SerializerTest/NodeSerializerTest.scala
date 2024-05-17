package org.grapheco.pandadb.SerializerTest

import org.grapheco.pandadb.serializer.{BaseSerializer, NodeSerializer, SpecialID}
import org.grapheco.pandadb.store.node.StoredNodeWithProperty
import org.junit.{Assert, Test}

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 7:34 下午 2022/1/26
 * @Modified By: LianxinGao
 */
class NodeSerializerTest extends SerializerTestBase {
  val id1 = 1L
  val id2 = 2L
  val labelIDs1 = Array(1)
  val labelIDs2 = Array(1, 2, 3)
  val props1: Map[Int, Any] = Map(1 -> 1, 2 -> 2L, 3 -> 3.0, 4 -> "4.00", 5 -> true, 6 -> Array(1, 2.0, "3.00", false))
  val props2: Map[Int, Any] = Map(7 -> 5, 8 -> 6.0f, 9 -> "7.0", 10 -> 8.0, 11 -> Array(3, 2.0, "1.00", true))
  val props1Bytes: Map[Int, Array[Byte]] = props1.map(kv => (kv._1, BaseSerializer.encodeAny(kv._2)))
  val props2Bytes: Map[Int, Array[Byte]] = props2.map(kv => (kv._1, BaseSerializer.encodeAny(kv._2)))

  @Test
  def encodeNodeKeyTest(): Unit ={
    val key1 = NodeSerializer.encodeNodeKey(id1, labelIDs1.head)
    val k1 = labelIDs1.map(f => (id1, f))

    Assert.assertTrue(Array(NodeSerializer.decodeNodeKey(key1)) sameElements k1)
  }


  @Test
  def encodeNodeLabelKeyTest(): Unit = {
    val labelKey1 = NodeSerializer.encodeNodeLabelKey(1, 233)
    val lk1 = NodeSerializer.decodeLabelIdInNodeLabelKey(labelKey1)
    val lk2 = NodeSerializer.decodeNodeIdInNodeLabelKey(labelKey1)
    Assert.assertEquals(lk1, 233)
    Assert.assertEquals(lk2, 1)

    val labelKey2 = NodeSerializer.encodeNodeLabelKey(666)
    val lk3 = NodeSerializer.decodeLabelIdInNodeLabelKey(labelKey2)
    val lk4 = NodeSerializer.decodeNodeIdInNodeLabelKey(labelKey2)
    Assert.assertEquals(lk3, SpecialID.NONE_LABEL_ID)
    Assert.assertEquals(lk4, 666)
  }

}
