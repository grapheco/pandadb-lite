package org.grapheco.pandadb.exception

/**
 * @Author renhao
 * @Description:
 * @Data 2023/2/8 14:02
 * @Modified By:
 */


class EntityNotFoundException (msg: String) extends PandaDBException(msg)
class NodeNotFoundException (msg: String) extends EntityNotFoundException(msg)
class RelationshipNotFoundException (msg: String) extends EntityNotFoundException(msg)
class LabelNotFoundException (msg: String) extends PandaDBException(msg)