package org.grapheco.pandadb.client

import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.composite.{LynxList, LynxMap}
import org.grapheco.lynx.types.property.{LynxBoolean, LynxFloat, LynxInteger, LynxString}
import org.grapheco.lynx.types.structural.{LynxElement, LynxNode, LynxPath, LynxRelationship}
import org.grapheco.lynx.types.time.{LynxDate, LynxDateTime}
import org.grapheco.pandadb.plugin.typesystem.AnyType
import org.grapheco.pandadb.util.Logging

/**
 * @Author renhao
 * @Description:
 * @Data 2023/2/18 01:21
 * @Modified By:
 */
object DataConversion extends Logging{

  def mapNode(node: LynxNode): PandaNode ={
    val props = node.keys.map(x => (x.value, node.property(x).get))
    PandaNode(node.id.value.toString.toLong, node.labels, props)
  }

  def mapRelation(lynxRelationship: LynxRelationship): PandaRelationship = {
    val props = lynxRelationship.keys.map(x => (x.value, lynxRelationship.property(x).get))
    PandaRelationship(lynxRelationship.id.toLynxInteger.value
      , lynxRelationship.startNodeId.toLynxInteger.value
      , lynxRelationship.endNodeId.toLynxInteger.value
      , lynxRelationship.relationType, props)
  }

  def mapLynxPath(lynxPath: LynxPath): LynxPath ={
    val elements: Seq[LynxElement] = lynxPath.elements.map(element => {
      element match {
        case r: LynxNode => mapNode(r)
        case r: LynxRelationship => mapRelation(r)
      }
    })
    LynxPath(elements)
  }

  def deLynxValue(lynxValue: LynxValue): Any = {
    lynxValue match {
      case r: LynxPath => mapLynxPath(r)
      case r: LynxInteger => r.value
      case r: LynxFloat => r.value
      case r: LynxString => r.value
      case r: LynxBoolean => r.value
      case r: LynxList => List(r.value.map(x => deLynxValue(x)))
      case r: LynxMap => r.v.map(x => (x._1, deLynxValue(x._2)))
      case r: LynxNode => mapNode(r.value)
      case r: LynxRelationship => mapRelation(r.value)
      case r: AnyType => r.lynxType.toString
      case r: LynxDate => r.value
      case r: LynxDateTime => r.value
      case _ => {
        logger.warn(s"Unexpected type of ${lynxValue}")
        null
      }
    }
  }
  import scala.jdk.CollectionConverters._
  def deLynxValueToJava(lynxValue: LynxValue): Object = {
    lynxValue match {
      case r: LynxList =>  List(r.value.map(x => deLynxValueToJava(x))).asJava
      case r: LynxPath => r.elements.map(element => {
        element match {
          case r: LynxNode => mapNode(r).toJPanda()
          case r: LynxRelationship => mapRelation(r).toJavaRelationship()
        }
      }).asJava
      case r: LynxMap => mapToHashMap(r.value)
      case r: LynxNode => mapNode(r.value).toJPanda()
      case r: LynxRelationship => mapRelation(r.value).toJavaRelationship()
      case _ => deLynxValue(lynxValue).asInstanceOf[java.lang.Object]
    }
  }

  def mapToHashMap(map:Map[String,LynxValue]): java.util.HashMap[String,Object] ={
    val resultMap = new java.util.HashMap[String,Object]()
    map.foreach(x=>{
      resultMap.put(x._1,deLynxValueToJava(x._2))
    })
    resultMap
  }
}
