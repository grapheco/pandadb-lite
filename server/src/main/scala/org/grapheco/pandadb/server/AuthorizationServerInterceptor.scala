package org.grapheco.pandadb.server
import io.grpc.{Context, Contexts, Metadata, ServerCall, ServerCallHandler, ServerInterceptor, Status}
import org.grapheco.pandadb.auth.AuthConstants
import org.grapheco.pandadb.util.Logging
class AuthorizationServerInterceptor extends ServerInterceptor with Logging {
  val jwtParser = io.jsonwebtoken.Jwts.parser.setSigningKey(AuthConstants.JWT_SIGNING_KEY)
  override def interceptCall[ReqT, RespT](call: ServerCall[ReqT, RespT], headers: Metadata, next: ServerCallHandler[ReqT, RespT]): ServerCall.Listener[ReqT] = {
    val value = headers.get(AuthConstants.AUTHORIZATION_METADATA_KEY)
    var status: Status = null
    if("org.grapheco.pandadb.network.PandaQueryService/auth" == call.getMethodDescriptor.getFullMethodName()) return next.startCall(call, headers)
    if (value == null) status = Status.UNAUTHENTICATED.withDescription("Authorization token is missing") else if (!value.startsWith(AuthConstants.BEARER_TYPE)) status = Status.UNAUTHENTICATED.withDescription("Unknown authorization type") else try {
      val token = value.substring(AuthConstants.BEARER_TYPE.length()).trim()
      val userName = jwtParser.parseClaimsJws(token).getBody.getSubject()
      val ctx = Context.current().withValue(AuthConstants.USER_NAME_CONTEXT_KEY, userName)
      return Contexts.interceptCall(ctx, call, headers, next)
    } catch {
      case e: Exception => status = Status.UNAUTHENTICATED.withDescription(e.getMessage()).withCause(e);
    }
    call.close(status, headers)
    new ServerCall.Listener[ReqT]() {}
  }
}