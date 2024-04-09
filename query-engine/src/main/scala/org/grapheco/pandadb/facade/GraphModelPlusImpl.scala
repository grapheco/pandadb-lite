package org.grapheco.pandadb.facade

import org.grapheco.aipm.rpc.netio.AIPMRPCClient
import org.grapheco.lynx.cypherplus.{Blob, GraphModelPlus, LynxBlob, SemanticComparator}
import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.composite.LynxList
import org.grapheco.lynx.types.property.{LynxNull, LynxString}
import org.grapheco.lynx.types.structural.HasProperty
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.util.PluginUtil
import org.opencypher.v9_0.expressions.VerNum

import java.io.{BufferedReader, ByteArrayInputStream, File, InputStreamReader}
import scala.language.postfixOps

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 12:29 2022/4/9
 * @Modified By:
 */
trait GraphModelPlusImpl extends GraphModelPlus {
//  lazy val aipmClient: AIPMRPCClient = new AIPMRPCClient(PandaInstanceContext.getAIPMClientIP)

  private def getFistLine(lynxBlob: LynxBlob): String ={
    val fis = new ByteArrayInputStream(lynxBlob.blob.toBytes())
    val reader = new BufferedReader(new InputStreamReader(fis))
    var firstLine = ""
    try {
      firstLine = reader.readLine()
    } catch {
      case e: Exception => println("Error reading the file: " + e.getMessage)
    } finally {
      reader.close()
    }
    firstLine
  }

  override def getSubProperty(value: LynxValue, subPropertyKey: String): LynxValue = {
    value match {
      case lynxBlob: LynxBlob => {
        LynxValue(PluginUtil.callBlobMethod(lynxBlob.blob, "subProperty")
          .getOrElse(throw new Exception(s"${lynxBlob.value.getClass.getName} does not have SubProperty $subPropertyKey"))(subPropertyKey))
//        LynxValue(getFistLine(value.asInstanceOf[LynxBlob]))
      }
      case LynxNull => LynxNull
      case _ => throw new Exception(s"Not supporting querying secondary properties of this data type")
//      case _ => LynxValue(aipmClient.getResult(subPropertyKey, value.asInstanceOf[LynxList].v.head.asInstanceOf[LynxBlob].blob.toBytes()))
    }
  }

  override def getSemanticComparator(algoName: Option[String]): SemanticComparator = {
    new SemanticComparator {
      override def compare(a: LynxValue, b: LynxValue): Option[Double] = {
        if (a.asInstanceOf[LynxList].v.isEmpty || b.asInstanceOf[LynxList].v.isEmpty) Some(0.0)
        else {
          val aStr = a.asInstanceOf[LynxList].v.head.asInstanceOf[LynxString].v.replaceAll("vector: ", "")
          val bStr = b.asInstanceOf[LynxList].v.head.asInstanceOf[LynxString].v.replaceAll("vector: ", "")
          val aArr: List[Double] = aStr.split("\n").map(_.toDouble).toList
          val bArr: List[Double] = bStr.split("\n").map(_.toDouble).toList
          Some(_featureFaceSimilarity(aArr, bArr))
        }
      }
    }
  }

  def _featureFaceSimilarity(feature1: List[Double], feature2: List[Double]): Double = {
    if (feature1.length != feature2.length) {
      throw new Exception("Face feature's length not equal.")
    }
    val delta: List[Double] = feature1.zip(feature2).map(pair => pair._1 - pair._2)
    val norm = math.sqrt(delta.map(math.pow(_, 2)).sum)
    val sim = 1 - norm
    sim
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
