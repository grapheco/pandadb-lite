package org.grapheco.pandadb.functions

import org.grapheco.lynx.func.LynxProcedure
import org.grapheco.lynx.types.composite.LynxList
import org.grapheco.lynx.types.property.{LynxNull, LynxString}
import org.grapheco.pandadb.facade.PandaTransactionImpl
import org.grapheco.pandadb.util.Logging
import org.json.JSONObject

class GraphBulkOperator(pandaTransactionImpl: PandaTransactionImpl) extends Logging {

  @LynxProcedure(name = "db.delete.relType")
  def deleteRelationByType(list: LynxList): LynxString = {
    list.value.foreach(relType => pandaTransactionImpl.deleteRelationsByType(relType.value.asInstanceOf[String]))
    LynxString(s"delete Relationship ${list.value.map(_.value.asInstanceOf[String]).mkString(";")}")
  }

  @LynxProcedure(name = "db.export.json")
  def export(label: LynxString, path: LynxString): LynxString = {
    val iter = pandaTransactionImpl.getNodeByLabel(label.value)
    import java.io.{File, FileWriter, BufferedWriter}

    val file = new File(s"${path.value}/${label.value}.json")
    val writer = new BufferedWriter(new FileWriter(file, true)) // 'true' enables appending

    while(iter.hasNext){
      val node = iter.next()
      val jo = new JSONObject()
      node.keys.foreach(key => {
        jo.put(key.value, node.property(key).getOrElse(LynxNull).value)
      })
      writer.write(jo.toString)
      writer.newLine()
    }
    writer.close()
    LynxString(s"Generate JSON file：${path.value}/${label.value}.json")
  }
}
