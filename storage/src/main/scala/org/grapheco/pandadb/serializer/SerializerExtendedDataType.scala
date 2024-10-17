package org.grapheco.pandadb.serializer

import org.grapheco.lynx.types.LynxType
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.plugin.PluginManager
import org.grapheco.pandadb.plugin.typesystem.{AnyType, TypeFactory, TypeFunctions}
import org.grapheco.pandadb.util.Logging

import java.io.File
import scala.collection.JavaConverters.{asScalaBufferConverter, asScalaSetConverter}
import scala.collection.mutable

/**
 * @Author renhao
 * @Description:
 * @Data 2024/6/20 19:09
 * @Modified By:
 */
object SerializerExtendedDataType extends Logging{

  private var pluginPath = System.getProperty("user.dir") + "/plugins"
  try{
    pluginPath = PandaInstanceContext.getPandaHome + "/plugins"
    logger.info(s"set the plugin path $pluginPath")
  }catch {
    case e: Exception=>logger.info(s"set the plugin path $pluginPath")
  }
  val file = new File(pluginPath)
  if(!file.exists()) file.mkdirs()
  private val pluginManager = new PluginManager(pluginPath)
  private val allTypes = pluginManager.typeManager.allTypes().asScala.toList.sortBy(x=>x.toString)

  //TODO dataTypeID Limit of int size 128
  private var dataTypeID = 23
  private val intToLynxType = mutable.Map[Int, LynxType]()
  private val lynxTypeToInt = mutable.Map[LynxType, Int]()

  allTypes.foreach(lynxType=> {
    intToLynxType.put(dataTypeID, lynxType)
    lynxTypeToInt.put(lynxType, dataTypeID)
    dataTypeID += 1
  })

  private val dataTypeMap =  allTypes.map(lynxType => (lynxType.toString.toLowerCase, lynxType)).toMap

  def getLynxTypeById(id: Int): LynxType = intToLynxType.get(id).get
  def getIdByLynxType(lynxType: LynxType): Int = lynxTypeToInt.get(lynxType).get

  def getTypeFactory(id: Int): TypeFactory[_ <: AnyType] = {
    pluginManager.factoryManager.getFactory(getLynxTypeById(id))
  }

  def getTypeClass(id: Int): Class[_ <: AnyType] = {
    pluginManager.typeManager.getType(getLynxTypeById(id))
  }

  def getFunctionsClass(): Seq[Class[_ <: TypeFunctions]] = {
      pluginManager.functionManager.getFunctions.asScala
  }

  def getExtendedDataTypeObject(dataType: String): Option[TypeFactory[_ <: AnyType]] = {
    dataTypeMap.get(dataType).map(pluginManager.factoryManager.getFactory(_))
  }
}
