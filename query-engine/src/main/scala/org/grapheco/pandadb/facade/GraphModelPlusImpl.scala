package org.grapheco.pandadb.facade

import org.grapheco.aipm.rpc.netio.AIPMRPCClient
import org.grapheco.lynx.cypherplus.{Blob, GraphModelPlus, LynxBlob, SemanticComparator}
import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.composite.LynxList
import org.grapheco.lynx.types.property.LynxString
import org.grapheco.lynx.types.structural.HasProperty
import org.grapheco.pandadb.PandaInstanceContext
import org.opencypher.v9_0.expressions.VerNum

import java.io.File

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 12:29 2022/4/9
 * @Modified By:
 */
trait GraphModelPlusImpl extends GraphModelPlus {
  lazy val aipmClient: AIPMRPCClient = new AIPMRPCClient(PandaInstanceContext.getAIPMClientIP)

  override def getSubProperty(value: LynxValue, subPropertyKey: String): LynxValue = {
    value match {
      case lynxBlob: LynxBlob => LynxValue(aipmClient.getResult(subPropertyKey, value.asInstanceOf[LynxBlob].blob.toBytes()))
      case _ => LynxValue(aipmClient.getResult(subPropertyKey, value.asInstanceOf[LynxList].v.head.asInstanceOf[LynxBlob].blob.toBytes()))
    }
  }

  override def getSemanticComparator(algoName: Option[String]): SemanticComparator = {
    new SemanticComparator {
      override def compare(a: LynxValue, b: LynxValue): Option[Double] = Some(0.0)
    }
  }

  override def getInternalBlob(bid: String): Blob = {
    Blob.fromFile(new File(""))
  }

  override def getSubPropertyAtVersion(value: LynxValue, subPropertyKey: String, versionNumber: VerNum): LynxValue = {
    //    ToDo: Not finished.
    LynxString("")
  }

  override def getPropertyAtVersion(hasProperty: HasProperty, propertyKeyName: String, versionNumber: VerNum): LynxValue = {
    // ToDo: Not finished.
    LynxString("")
  }
}
