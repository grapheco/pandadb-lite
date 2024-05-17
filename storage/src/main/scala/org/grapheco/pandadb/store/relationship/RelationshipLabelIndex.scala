package org.grapheco.pandadb.store.relationship

import org.grapheco.pandadb.serializer.{BaseSerializer, RelationshipSerializer}
import org.grapheco.pandadb.store.meta.TypeManager._
import org.grapheco.pandadb.store.storage.KeyValueDB

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 12:42 下午 2022/2/4
 * @Modified By:
 */

class RelationshipLabelIndex(db: KeyValueDB) {

  def set(labelId: TypeId, relId: RelationshipId): Unit = db.put(BaseSerializer.encodeLong(relId), BaseSerializer.encodeInt(labelId))

  def delete(relId: RelationshipId): Unit = db.delete(BaseSerializer.encodeLong(relId))

  def getTypeId(relId: RelationshipId): Option[TypeId] = {
    val value = db.get(BaseSerializer.encodeLong(relId))
    if(value != null) Some(BaseSerializer.decodeInt(value))
    else None
  }

  def close(): Unit = db.close()

}

