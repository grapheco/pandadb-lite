package org.grapheco.pandadb.store.index

import org.grapheco.pandadb.store.meta.TypeManager.{LabelId, PropertyId}

//todo extend with lynxindex
case class PandadbIndex(id: Int, labelId: LabelId, propertyIds: Set[PropertyId], status: Int, driver: String)

object IndexStatus extends Enumeration {
  val ready = Value(1)
  val indexing = Value(2)
  val deleting = Value(3)
}