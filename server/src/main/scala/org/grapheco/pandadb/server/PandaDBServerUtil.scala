package org.grapheco.pandadb.server

import org.grapheco.lynx.LynxResult
import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.composite.{LynxList, LynxMap}
import org.grapheco.lynx.types.structural.{LynxNode, LynxPath, LynxRelationship}
import org.json.JSONObject

import java.util
import scala.collection.JavaConverters.asJavaIterableConverter

/**
 * @Author renhao
 * @Description:
 * @Data 2024/7/15 16:50
 * @Modified By:
 */
object PandaDBServerUtil {

  private def lynxNodeToJson(e: LynxNode): JSONObject = {
    val hashMap = new util.HashMap[String, Object]()
    hashMap.put("elementId", e.id.toLynxInteger.value.asInstanceOf[java.lang.Long])
    hashMap.put("labels", e.labels.map(_.value).asJava)
    val propMap = new util.HashMap[String, Object]()
    e.keys.map(key=>propMap.put(key.value, e.property(key).get.value.asInstanceOf[Object]))
    hashMap.put("properties", propMap)
    new JSONObject(hashMap)
  }
  def lynxRelationshipToJson(e: LynxRelationship): JSONObject = {
    val hashMap = new util.HashMap[String, Object]()
    hashMap.put("elementId", e.id.toLynxInteger.value.asInstanceOf[java.lang.Long])
    hashMap.put("types", e.lynxType.toString)
    hashMap.put("startId", e.startNodeId.toLynxInteger.value.asInstanceOf[java.lang.Long])
    hashMap.put("endId", e.endNodeId.toLynxInteger.value.asInstanceOf[java.lang.Long])
    val propMap = new util.HashMap[String, Object]()
    e.keys.map(key=>propMap.put(key.value, e.property(key).get.value.asInstanceOf[Object]))
    hashMap.put("properties", propMap)
    new JSONObject(hashMap)
  }

  def lynxValueTOJsonObject(lynxValue: LynxValue): Any = {
    lynxValue match {
      case e: LynxNode =>lynxNodeToJson(e)

      case e: LynxRelationship => lynxRelationshipToJson(e)

      case e: LynxPath => e.elements.map(element=>{
        element match {
          case n: LynxNode => lynxNodeToJson(n)
          case n: LynxRelationship => lynxRelationshipToJson(n)
          case _ => null
        }
      }).asJava

      case e: LynxMap => {
        val hashMap = new util.HashMap[String, Object]()
        e.value.foreach(kv=>hashMap.put(kv._1, lynxValueTOJsonObject(kv._2).asInstanceOf[Object]))
        hashMap
      }
      case e: LynxList => {
        e.value.map(lynxValueTOJsonObject(_)).asJava
      }

      case _ => lynxValue.value
    }
  }

  def lynxResultToJson(lynxResult: LynxResult): Iterator[JSONObject] = {
    lynxResult.records().map(record=>{
      val cols: Map[String, Int] = record.cols
      val values: Seq[LynxValue] = record.values
      val hashMap = new util.HashMap[String,Object]()
      cols.map(kv => (kv._1, (values(kv._2))))
        .map(kv=> hashMap.put(kv._1, lynxValueTOJsonObject(kv._2).asInstanceOf[Object]))
      new JSONObject(hashMap)
    })
  }
}
