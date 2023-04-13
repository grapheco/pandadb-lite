package org.grapheco.pandadb.store.index

import org.grapheco.pandadb.store.meta.TypeManager.{LabelId, PropertyId}

//todo extend with lynxindex
case class Index(name: String, labelId: LabelId, propertyIds: Set[PropertyId], metaData: Map[String, Any])