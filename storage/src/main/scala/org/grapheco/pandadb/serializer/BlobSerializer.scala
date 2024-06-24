//package org.grapheco.pandadb.serializer
//
//import scala.reflect.runtime.{universe => ru}
//import io.netty.buffer.PooledByteBufAllocator
///**
// * @Author: RenHao
// * @Description:
// * @Date: Created at 4/1/24 2:02 PM
// * @Modified By:
// */
//object BlobSerializer extends BaseSerializer {
//
//  val allocator: PooledByteBufAllocator = PooledByteBufAllocator.DEFAULT
//
//  def getStaticClass(className: String): Any = {
//    val mirror = ru.runtimeMirror(getClass.getClassLoader)
//    val classSymbol = mirror.staticClass(className)
//    val classMirror = mirror.reflectClass(classSymbol)
//    classMirror.reflectConstructor(classSymbol.typeSignature.decl(ru.termNames.CONSTRUCTOR).asMethod).apply()
//  }
//
//  def encodeBlob(className: String, blobBytes: Array[Byte]): Array[Byte] = {
//    val strArray = BaseSerializer.encodeString(className)
//    strArray ++ blobBytes
//  }
//
//  def decodeBlob(byteWithClassName: Array[Byte]): (String, Array[Byte]) = {
//    val _bytebuf = allocator.directBuffer()
//    _bytebuf.writeBytes(byteWithClassName)
//    _bytebuf.readByte() // drop the String Flag
//    val className = _decodeStringWithoutFlag(_bytebuf)
//    val byteArr: Array[Byte] = new Array[Byte](_bytebuf.readableBytes())
//    _bytebuf.readBytes(byteArr)
//    _bytebuf.release()
//    (className, byteArr)
//  }
//}
