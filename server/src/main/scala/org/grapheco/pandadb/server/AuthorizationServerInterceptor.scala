package org.grapheco.pandadb.server
import io.grpc.Metadata.ASCII_STRING_MARSHALLER
import io.grpc.{Context, Contexts, Metadata, ServerCall, ServerCallHandler, ServerInterceptor, Status}
import io.jsonwebtoken.Jwts
import org.grapheco.pandadb.AuthConstants
import org.grapheco.pandadb.util.Logging
class AuthorizationServerInterceptor extends ServerInterceptor with Logging {

  private val parser = Jwts.parser().setSigningKey(AuthConstants.JWT_SIGNING_KEY)

  override def interceptCall[ReqT, RespT](serverCall: ServerCall[ReqT, RespT], metadata: Metadata, serverCallHandler: ServerCallHandler[ReqT, RespT]): ServerCall.Listener[ReqT] = {
    logger.info(s"请求方法：${serverCall.getMethodDescriptor.}")
    val value = metadata.get(AuthConstants.AUTHORIZATION_METADATA_KEY)
    var status: Status = null
    if (value == null) {
      status = Status.UNAUTHENTICATED.withDescription("Authorization token is missing")
    } else if (!value.startsWith(AuthConstants.BEARER_TYPE)) {
      status = Status.UNAUTHENTICATED.withDescription("Unknown authorization type")
    } else {
      try {
        val token = value.substring(AuthConstants.BEARER_TYPE.length()).trim()
        val claims = parser.parseClaimsJws(token)
        val userId = 2
        val ctx = Context.current().withValue(AuthConstants.USER_ID_CONTEXT_KEY, userId)
        return Contexts.interceptCall(ctx, serverCall, metadata, serverCallHandler);
      } catch{
        case e: Exception =>  status = Status.UNAUTHENTICATED.withDescription(e.getMessage()).withCause(e);
      }
    }

    serverCall.close(status, metadata);
    new ServerCall.Listener[ReqT]() {
      // noop
    };
  }
}