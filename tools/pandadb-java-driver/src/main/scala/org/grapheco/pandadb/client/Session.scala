package org.grapheco.pandadb.client

import org.grapheco.lynx.LynxResult

/**
 * @Author renhao
 * @Description:
 * @Data 2024/8/6 09:56
 * @Modified By:
 */
trait Session extends AutoCloseable{

  def beginTransaction(): Transaction
  def run(stat: String, params: Map[String, Any] = Map.empty[String, Any]): LynxResult
  def close()
}
