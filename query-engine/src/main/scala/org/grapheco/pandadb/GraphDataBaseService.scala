package org.grapheco.pandadb

import org.grapheco.lynx.LynxResult
import org.grapheco.pandadb.facade.PandaTransaction

/**
 * @Author renhao
 * @Description:
 * @Data 2024/5/30 15:57
 * @Modified By:
 */
trait GraphDataBaseService {

  def cypherTransactionally(cypher:String, params: Map[String, Any] = Map.empty[String, Any]): LynxResult

  def beginTransaction(): PandaTransaction

  def close(): Unit

}
