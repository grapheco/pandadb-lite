package org.grapheco.pandadb.store.meta

import org.grapheco.pandadb.serializer.MetaDataSerializer
import org.grapheco.pandadb.store.meta.TypeManager.KeyType
import org.grapheco.pandadb.store.storage.KeyValueDB

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 12:19 下午 2022/2/1
 * @Modified By:
 */
class NodeLabelNameStore(kvDB: KeyValueDB) extends NameStore {
  override val db: KeyValueDB = kvDB
  override val key2ByteArrayFunc: Int => Array[Byte] = MetaDataSerializer.encodeNodeLabelKey
  override val keyPrefixFunc: () => Array[Byte] = () => Array(KeyType.NodeLabel.id.toByte)
  override val initInt: Int = 100000
  loadAll()
}
