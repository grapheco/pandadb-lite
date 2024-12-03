package org.grapheco.pandadb.functions

import org.grapheco.lynx.func.LynxProcedure
import org.grapheco.lynx.types.composite.LynxList
import org.grapheco.lynx.types.property.LynxString
import org.grapheco.pandadb.facade.PandaTransactionImpl
import org.grapheco.pandadb.util.Logging

class GraphBulkOperator(pandaTransactionImpl: PandaTransactionImpl) extends Logging {

  @LynxProcedure(name = "db.delete.relType")
  def deleteRelationByType(list: LynxList): LynxString = {
    list.value.foreach(relType => pandaTransactionImpl.deleteRelationsByType(relType.value.asInstanceOf[String]))
    LynxString(s"delete Relationship ${list.value.map(_.value.asInstanceOf[String]).mkString(";")}")
  }
}
