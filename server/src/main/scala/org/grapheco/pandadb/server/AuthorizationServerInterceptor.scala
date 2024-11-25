package org.grapheco.pandadb.server
import io.grpc.{Context, Contexts, Metadata, ServerCall, ServerCallHandler, ServerInterceptor, Status}
import org.grapheco.pandadb.auth.AuthConstants
import org.grapheco.pandadb.util.Logging
import org.grapheco.pandadb.util.IPRangeChecker

import java.net.InetSocketAddress

class AuthorizationServerInterceptor extends ServerInterceptor with Logging {
  private val jwtParser = io.jsonwebtoken.Jwts.parserBuilder().setSigningKey(AuthConstants.JWT_SIGNING_KEY).build()
  override def interceptCall[ReqT, RespT](call: ServerCall[ReqT, RespT], headers: Metadata, next: ServerCallHandler[ReqT, RespT]): ServerCall.Listener[ReqT] = {
    var status: Status = null
    val ip = call.getAttributes.get(io.grpc.Grpc.TRANSPORT_ATTR_REMOTE_ADDR).asInstanceOf[InetSocketAddress].getAddress
    if (!IPRangeChecker.isIpInWhiteList(ip)) {
      status = Status.UNAUTHENTICATED.withDescription(s"client IP$ip is not in white list")
    } else {
      if (bypassMethod(call)) return next.startCall(call, headers)
      val authValue = headers.get(AuthConstants.AUTHORIZATION_METADATA_KEY)
      if (authValue == null) status = Status.UNAUTHENTICATED.withDescription("Authorization token is missing") else if (!authValue.startsWith(AuthConstants.BEARER_TYPE)) status = Status.UNAUTHENTICATED.withDescription("Unknown authorization type") else try {
        val token = authValue.substring(AuthConstants.BEARER_TYPE.length()).trim()
        val connInfo = jwtParser.parseClaimsJws(token).getBody.getSubject.split(",", 2)
        val ctx = Context.current().withValue(AuthConstants.USER_CONTEXT_KEY, connInfo(1)).withValue(AuthConstants.CHANNEL_CONTEXT_KEY, connInfo(0)).withValue(AuthConstants.USER_IP_KEY, ip)
        return Contexts.interceptCall(ctx, call, headers, next)
      } catch {
        case e: Exception => status = Status.UNAUTHENTICATED.withDescription(e.getMessage).withCause(e);
      }
    }
    call.close(status, headers)
    new ServerCall.Listener[ReqT]() {}
  }
  private def bypassMethod[ReqT, RespT](call: ServerCall[ReqT, RespT]): Boolean = {
    val methodName = call.getMethodDescriptor.getFullMethodName
    if(methodName == "org.grapheco.pandadb.network.PandaQueryService/auth") return true
    false
  }
}