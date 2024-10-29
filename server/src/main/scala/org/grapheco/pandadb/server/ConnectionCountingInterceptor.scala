package org.grapheco.pandadb.server

import io.grpc._
import org.grapheco.pandadb.facade.PandaTransaction
import org.grapheco.pandadb.network.Query
import org.grapheco.pandadb.util.Logging

import java.util.concurrent.atomic.AtomicInteger
import scala.collection.concurrent.TrieMap

//TODO remove
/**
 * @Author renhao
 * @Description:
 * @Data 2024/8/7 17:08
 * @Modified By:
 */
class ConnectionCountingInterceptor(txMap: TrieMap[String, PandaTransaction]) extends ServerInterceptor with Logging {
  private val activeConnections = new AtomicInteger(0)
  private val requestParams = TrieMap[ServerCall[_, _], Any]()

  override def interceptCall[ReqT, RespT](
                                           call: ServerCall[ReqT, RespT],
                                           headers: Metadata,
                                           next: ServerCallHandler[ReqT, RespT]
                                         ): ServerCall.Listener[ReqT] = {

    activeConnections.incrementAndGet()

    val listener = next.startCall(call, headers)

    new ForwardingServerCallListener.SimpleForwardingServerCallListener[ReqT](listener) {
      override def onMessage(message: ReqT): Unit = {

        requestParams.put(call, message)
        super.onMessage(message)
      }

      override def onComplete(): Unit = {

        activeConnections.decrementAndGet()
        requestParams.remove(call)
        super.onComplete()
      }

      override def onCancel(): Unit = {

        activeConnections.decrementAndGet()
        handleForcedTermination(call)
        requestParams.remove(call)
        super.onCancel()
      }
    }
  }

  def getActiveConnections: Int = activeConnections.get()

  private def handleForcedTermination(call: ServerCall[_, _]): Unit = {
    val param = requestParams.get(call)
    param match {
      case Some(request) =>
        request match {
          case txId: Query.TransactionId => txMap.getOrElse(txId.getTxId, throw new Exception("this transaction failed to initialize or has already been closed")).close()
          case quertWithId: Query.QueryRequestWithId =>
            txMap.getOrElse(quertWithId.getTxId, throw new Exception("this transaction failed to initialize or has already been closed")).close()
        }
        logger.debug(s"Connection terminated. Last request: $request")
      case None =>
        logger.debug("Connection terminated. No request recorded.")
    }
  }
}


