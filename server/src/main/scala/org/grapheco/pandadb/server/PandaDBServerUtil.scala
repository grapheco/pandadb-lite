package org.grapheco.pandadb.server

import org.grapheco.lynx.LynxResult
import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.composite.{LynxList, LynxMap}
import org.grapheco.lynx.types.structural.{LynxNode, LynxPath, LynxRelationship}
import org.grapheco.pandadb.plugin.typesystem.AnyType
import org.json.{JSONArray, JSONObject}

import java.util
import java.util.Base64
import scala.collection.JavaConverters.asJavaIterableConverter

/**
 * @Author renhao
 * @Description:
 * @Data 2024/7/15 16:50
 * @Modified By:
 */
object PandaDBServerUtil {

  def lynxNodeToJson(e: LynxNode): JSONObject = {
    val hashMap = new util.HashMap[String, Object]()
    hashMap.put("elementId", e.id.toLynxInteger.value.asInstanceOf[java.lang.Long])
    hashMap.put("labels", e.labels.map(_.value).asJava)
    val propMap = new util.HashMap[String, Object]()
    e.keys.map(key=>propMap.put(key.value, lynxValueToJsonObject(e.property(key).get).asInstanceOf[Object]))
    hashMap.put("properties", propMap)
    new JSONObject(hashMap)
  }
  def lynxRelationshipToJson(e: LynxRelationship): JSONObject = {
    val hashMap = new util.HashMap[String, Object]()
    hashMap.put("elementId", e.id.toLynxInteger.value.asInstanceOf[java.lang.Long])
    hashMap.put("types", e.relationType.get.toString)
    hashMap.put("startId", e.startNodeId.toLynxInteger.value.asInstanceOf[java.lang.Long])
    hashMap.put("endId", e.endNodeId.toLynxInteger.value.asInstanceOf[java.lang.Long])
    val propMap = new util.HashMap[String, Object]()
    e.keys.map(key=>propMap.put(key.value, lynxValueToJsonObject(e.property(key).get).asInstanceOf[Object]))
    hashMap.put("properties", propMap)
    new JSONObject(hashMap)
  }

  def lynxPathToJsonObject(lynxPath: LynxPath): JSONObject = {
    val elements = lynxPath.elements
    var index = 0
    val jo = new JSONObject()
    val jaResult = new JSONArray()
    while (index < elements.length){
      index += 2
      if(index < elements.length){
        val node1 = elements(index-2).asInstanceOf[LynxNode]
        val relationship = elements(index-1).asInstanceOf[LynxRelationship]
        val node2 = elements(index).asInstanceOf[LynxNode]
        val ja = new JSONObject()
        val startId = relationship.startNodeId
        if(node1.id == startId){
          ja.put("start",lynxNodeToJson(node1))
          ja.put("relation",lynxRelationshipToJson(relationship))
          ja.put("end", lynxNodeToJson(node2))
        }else{
          ja.put("end",lynxNodeToJson(node1))
          ja.put("start",lynxNodeToJson(node2))
          ja.put("relation", lynxRelationshipToJson(relationship))
        }
        jaResult.put(ja)
      }
    }
    jo.put("segments", jaResult)
    jo.put("start", lynxNodeToJson(lynxPath.startNode.get))
    jo.put("end", lynxNodeToJson(lynxPath.endNode.get))
    jo.put("length", jaResult.length())
    jo
  }

  def lynxValueToJsonObject(lynxValue: LynxValue): Any = {
    lynxValue match {
      case e: LynxNode =>lynxNodeToJson(e)

      case e: LynxRelationship => lynxRelationshipToJson(e)

      case e: LynxPath => lynxPathToJsonObject(e)

      case e: LynxMap => {
        val hashMap = new util.HashMap[String, Object]()
        e.value.foreach(kv=>hashMap.put(kv._1, lynxValueToJsonObject(kv._2).asInstanceOf[Object]))
        hashMap
      }
      case e: LynxList => {
        e.value.map(lynxValueToJsonObject(_)).asJava
      }
      case e: AnyType => {
        val jo = new JSONObject()
        jo.put("bytes", Base64.getEncoder.encodeToString(e.serialize()))
        jo.put("info", e.toString)
        jo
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
        .map(kv=> hashMap.put(kv._1, lynxValueToJsonObject(kv._2).asInstanceOf[Object]))
      new JSONObject(hashMap)
    })
  }
}
