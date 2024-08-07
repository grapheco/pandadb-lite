package org.grapheco.pandadb.client

import org.grapheco.lynx.LynxResult
import org.grapheco.pandadb.client.util.Futures
import org.grapheco.pandadb.util.Logging

/**
 * @Author renhao
 * @Description:
 * @Data 2024/8/6 17:03
 * @Modified By:
 */
class InternalSession(networkSession: NetworkSession) extends Session with Logging{

  override def beginTransaction(): Transaction =
    Futures.blockingGet[Transaction](networkSession.beginTransactionAsync(), ()=>logger.warn("Thread interrupted while starting a transaction"))

  override def run(stat: String, params: Map[String, Any]): LynxResult =
    Futures.blockingGet[LynxResult](networkSession.runAsync(stat, params), ()=>{logger.warn("Thread interrupted while running query in session")})

  override def close(): Unit =
    Futures.blockingGet(networkSession.close(), ()=>logger.warn("Thread interrupted while closing the session"))
}
