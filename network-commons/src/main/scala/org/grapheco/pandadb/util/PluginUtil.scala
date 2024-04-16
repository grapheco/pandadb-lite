package org.grapheco.pandadb.util

import java.util.jar.JarFile
import scala.collection.mutable.ListBuffer

import scala.reflect.runtime.{universe => ru}
import scala.reflect.runtime.universe.MethodMirror

/**
 * @Author: RenHao
 * @Description:
 * @Date: Created at 4/2/24 10:02 AM
 * @Modified By:
 */
object PluginUtil extends Logging {

  private val mirror: ru.Mirror = ru.runtimeMirror(getClass.getClassLoader)

  def getPluginClassNames(): Seq[String] = {
    val jarPath = System.getProperty("user.dir") + "/plugins"
    var jarFiles: Array[java.net.URL] = Array.empty
    try{
      jarFiles = new java.io.File(jarPath).listFiles.filter(_.getName.endsWith(".jar")).map(_.toURI.toURL)
    }catch {
      case exception: Exception =>
    }
    jarFiles.flatMap(jarFile => {
      val entries = new JarFile(jarFile.getFile).entries()
      val l = ListBuffer[String]()
      while (entries.hasMoreElements) {
        val entry = entries.nextElement()
        if (!entry.isDirectory && entry.getName.endsWith(".class")) {
          val className = entry.getName.replaceAll("/", ".").replace(".class", "")
          l += className
        }
      }
      l
    }).filterNot(p=>p.contains("$"))
  }

  def getClassNamesByInterface(interfaceName:String): Seq[String] = {
    val l = ListBuffer[String]()
    l += "org.grapheco.pandadb.functions.FullTextIndexFunctions"
    l += "org.grapheco.pandadb.functions.PandadbStatics"
    l ++= getPluginClassNames().filter(className => {
      try{
        val classSymbol = mirror.staticClass(className)
        val instance = mirror.reflectClass(classSymbol).symbol.baseClasses
        val defaultFunctionsType = mirror.staticClass(interfaceName).toType
        instance.exists(_.asClass.toType <:< defaultFunctionsType)
      }catch {
        case e:Throwable => false
        case e:Exception => false
      }
    }).filterNot(p=>p=="org.grapheco.lynx.cypherplus.DefaultFunctions")
      .filterNot(p=>p=="org.grapheco.lynx.cypherplus.BlobExpand")
  }

  //Calling methods of companion classes based on their names
  def callCompanionMethod(objectName:String,methodName:String,param:String): Any = {
    val classSymbol = mirror.staticModule(objectName)
    val instance = mirror.reflectModule(classSymbol).instance
    val m = instance.getClass.getDeclaredMethod(methodName, Array(classOf[String]): _*)
    m.invoke(instance, param)
  }

  def getCompanionMethod(objectName:String,methodName:String): (Any, java.lang.reflect.Method) ={
    val classSymbol = mirror.staticModule(objectName)
    val instance = mirror.reflectModule(classSymbol).instance
    val m:java.lang.reflect.Method = instance.getClass.getDeclaredMethods.find(m=>m.getName==methodName)
      .getOrElse(throw new Exception(s"Attribute definition error Method $methodName does not exist in ${objectName}"))
    (instance, m)
  }

  //Calling method of property class based on method name
  def callBlobMethod(proClass:Any, methodName:String): Option[MethodMirror] ={
    val instanceMirror = mirror.reflect(proClass)
    try{
      val methodSymbol= instanceMirror.symbol.info.decl(ru.TermName(methodName)).asMethod
      val methodMirror: MethodMirror = instanceMirror.reflectMethod(methodSymbol)
      Option(methodMirror)
    }catch {
      case e:Exception => None
    }


  }

}
