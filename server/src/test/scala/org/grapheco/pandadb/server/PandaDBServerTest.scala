package org.grapheco.pandadb.server

import io.grpc.netty.shaded.io.netty.buffer.ByteBuf
import org.grapheco.lynx.{LynxRecord, LynxResult}
import org.grapheco.lynx.lynxrpc.{LynxByteBufFactory, LynxValueDeserializer, LynxValueSerializer}
import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.composite.LynxMap
import org.grapheco.lynx.types.property.LynxString
import org.grapheco.pandadb.GraphDataBaseBuilder
import org.grapheco.pandadb.facade.{GraphDataBaseService, PandaTransactionImpl}
import org.junit.Test

/**
 * @Author: RenHao
 * @Description:
 * @Date: Created at 3/26/24 2:44 PM
 * @Modified By:
 */
class PandaDBServer(dbPath: String) {

  def getRecords(lynxResult: LynxResult): Iterator[LynxRecord] = {
    lynxResult.records()
  }

  val db: GraphDataBaseService = GraphDataBaseBuilder.newEmbeddedDatabase(dbPath)
  def query(cypher: String, params: Map[String, Any] = Map.empty[String, Any]): Iterator[Array[Byte]] ={
    val result: Iterator[LynxRecord] = db.executeQuery[Iterator[LynxRecord]](cypher, getRecords, params)
    /**
     * result返回的结果经过反序列化，
     * 要经过bolt协议，需要将result重新序列化
     * 然后再在客户端反序列化
     * 目前GraphFace API查询出来的数据都自动反序列化
     * 需要将查询出的数据不进行反序列化，直接传输
     * 拆分工作量较大，可以考虑先利用LynxRpcPlus里面工具进行序列化和反序列化
     * */

    val lynxValueSerializer: LynxValueSerializer = new LynxValueSerializer
    val byteBuf: ByteBuf = LynxByteBufFactory.getByteBuf
    if (!result.hasNext) {
      return Iterator.empty
    }
    result.map(record=>{
      val map = LynxMap(record.cols.map(kv => (kv._1, record.values(kv._2))))
      LynxByteBufFactory.exportBuf(lynxValueSerializer.encodeLynxValue(byteBuf, map))
    })
  }
  def close(): Unit ={
    db.close()
  }

}

class PandaDBClient{
  //通过bolt协议获取server实例
  val pandaDBServer =new PandaDBServer(System.getProperty("user.dir")+"/src/main/resources/graph.db")
  def query(cypher: String, params: Map[String, Any] = Map.empty[String, Any]): Iterator[Map[String, LynxValue]] ={
    val iter = pandaDBServer.query(cypher, params)
    if(!iter.hasNext){
      return Iterator(Map(""->LynxValue("")))
    }
    val lynxValueDeserializer: LynxValueDeserializer = new LynxValueDeserializer
    val byteBuf: ByteBuf = LynxByteBufFactory.getByteBuf
    iter.map(record=>{
      lynxValueDeserializer.decodeLynxValue(byteBuf.writeBytes(record)).asInstanceOf[LynxMap].value
    })
  }


  def close(): Unit ={
    pandaDBServer.close()
  }
}

class PandaDBCSTest(){

  @Test
  def test(): Unit ={
    val client = new PandaDBClient
    client.query("create (p:Person{name:'Tom', age:18})")
    val result = client.query("match (p:Person) return p.name as name,p.age as age")
    result.foreach(kv => {
      print("name:"+kv.get("name").getOrElse("")+" | ")
      println("age:"+kv.get("age").getOrElse(""))
    })
    client.close()
  }
}


