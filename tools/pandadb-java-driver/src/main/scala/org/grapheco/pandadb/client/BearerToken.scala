package org.grapheco.pandadb.client
import io.grpc.{CallCredentials, Metadata}
import org.grapheco.pandadb.auth.AuthConstants

import java.util.concurrent.Executor
import io.grpc.Status

class BearerToken(private val value: String)  extends CallCredentials {

  override def applyRequestMetadata(requestInfo: CallCredentials.RequestInfo, appExecutor: Executor, applier: CallCredentials.MetadataApplier): Unit = {
    appExecutor.execute(() => {
      try {
        val headers: Metadata = new Metadata()
        headers.put(AuthConstants.AUTHORIZATION_METADATA_KEY, String.format("%s %s", AuthConstants.BEARER_TYPE, value))
        applier.apply(headers)
      } catch {
        case e: Throwable =>
          applier.fail(Status.UNAUTHENTICATED.withCause(e))
      }
    })
  }

  override def thisUsesUnstableApi(): Unit = {}
}
