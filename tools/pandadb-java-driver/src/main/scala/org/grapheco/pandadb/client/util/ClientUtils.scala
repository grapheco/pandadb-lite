package org.grapheco.pandadb.client

import io.grpc.netty.shaded.io.netty.buffer.ByteBuf
import org.grapheco.lynx.{LynxRecord, LynxResult}
import org.grapheco.lynx.lynxrpc.{LynxByteBufFactory, LynxValueDeserializer}
import org.grapheco.lynx.types.{DefaultTypeSystem, LynxValue}
import org.grapheco.lynx.types.composite.{LynxList, LynxMap}
import org.grapheco.lynx.types.property.LynxString
import org.grapheco.lynx.util.FormatUtils
import org.grapheco.pandadb.network.Query
import org.grapheco.pandadb.util.Logging


/**
 * @Author renhao
 * @Description:
 * @Data 2024/7/9 10:53
 * @Modified By:
 */
object ClientUtils extends Logging{

  def deQueryResponse(response: Iterator[Query.QueryResponse]): LynxResult = {
    val types = new DefaultTypeSystem
    val lynxValueDeserializer: LynxValueDeserializer = new LynxValueDeserializer
    val byteBuf: ByteBuf = LynxByteBufFactory.getByteBuf
    var columnMap = Map.empty[String, Int]
    if (response.hasNext) {
      val resp = response.next()
      columnMap = lynxValueDeserializer.decodeLynxValue(byteBuf.writeBytes(resp.getResultInBytes.toByteArray))
        .asInstanceOf[LynxMap].value
        .map(kv => (kv._1, kv._2.value.asInstanceOf[Long].toInt))
      byteBuf.clear()
    }
    if(columnMap.isEmpty && response.hasNext){
      val exceptionLynxMessage = lynxValueDeserializer.decodeLynxValue(byteBuf.writeBytes(response.next().getResultInBytes.toByteArray))
      byteBuf.clear()
      exceptionLynxMessage match {
        case v: LynxString => throw new ServerException(v.value)
        case _ =>
      }
    }
    val recordSeq: Iterator[Seq[LynxValue]] = response.map(resp =>{
      val record = lynxValueDeserializer.decodeLynxValue(byteBuf.writeBytes(resp.getResultInBytes.toByteArray))
      var seqValues: List[LynxValue] = List.empty[LynxValue]
      record match {
        case v : LynxList => seqValues = v.value
        case v : LynxString => throw new ServerException(v.value)
        case _ =>
      }
      byteBuf.clear()
      seqValues
    })
    val recordsIter = recordSeq.map(list => {
      LynxRecord(columnMap, list)
    })
    new LynxResult {
      override def show(limit: Int): Unit =
        FormatUtils.printTable(columnMap.toSeq.sortBy(_._2).map(_._1), recordsIter.take(limit).map(_.values).toSeq.map(_.map(types.format(_))))

      override def cache(): LynxResult = new LynxResult {
        val cached = recordsIter.toSeq
        logger.debug("cache lynxResult")
        cached.foreach(values => logger.debug(values.values.mkString(",")))

        override def show(limit: Int): Unit = FormatUtils.printTable(columnMap.toSeq.sortBy(_._2).map(_._1), cached.take(limit).map(_.values).map(_.map(types.format(_))))

        override def cache(): LynxResult = this

        override def columns(): Seq[String] = columnMap.keys.toSeq

        override def records(): Iterator[LynxRecord] = cached.toIterator

        override def asString(): String = FormatUtils.resultAsString(columnMap.toSeq.sortBy(_._2).map(_._1), cached.map(_.values).map(_.map(types.format(_))))
      }

      override def columns(): Seq[String] = columnMap.keys.toSeq

      override def records(): Iterator[LynxRecord] = recordsIter

      override def asString(): String =
        FormatUtils.resultAsString(columnMap.toSeq.sortBy(_._2).map(_._1), recordsIter.map(_.values).toSeq.map(_.map(types.format(_))))

    }
  }
}

class ServerException(message:String) extends Exception(message: String)