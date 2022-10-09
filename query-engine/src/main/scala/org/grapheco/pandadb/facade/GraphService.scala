package org.grapheco.pandadb.facade

import org.grapheco.lynx.types.structural.LynxId
import org.grapheco.lynx.{LynxResult}

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 16:31 2022/3/31
 * @Modified By:
 */
trait GraphService {

  def cypher(query: String, parameters: Map[String, Any] = Map.empty): LynxResult

  def close(): Unit

  def addNode(nodeProps: Map[String, Any], labels: String*): LynxId

  def nodeSetProperty(id: LynxId, key: String, value: Any): Unit

  def nodeRemoveProperty(id: LynxId, key: String): Unit

  def nodeAddLabel(id: LynxId, label: String): Unit

  def nodeRemoveLabel(id: LynxId, label: String): Unit

  def deleteNode(id: LynxId): Unit

  def addRelation(label: String, from: Long, to: Long, relProps: Map[String, Any]): LynxId

  def relationSetProperty(id: LynxId, key: String, value: Any): Unit

  def relationRemoveProperty(id: LynxId, key: String): Unit

  def relationAddLabel(id: LynxId, label: String): Unit

  def relationRemoveLabel(id: LynxId, label: String): Unit

  def deleteRelation(id: LynxId): Unit

  def createIndexOnNode(label: String, props: Set[String]): Unit

  def createIndexOnRelation(typeName: String, props: Set[String]): Unit
}
