package org.grapheco.pandadb.auth

import io.grpc.Metadata
import io.grpc.Context
import io.grpc.Context.Key
import io.grpc.Metadata.ASCII_STRING_MARSHALLER
import io.jsonwebtoken.SignatureAlgorithm
import io.jsonwebtoken.security.Keys.secretKeyFor

import java.net.InetAddress
import javax.crypto.SecretKey

object AuthConstants {
  val JWT_SIGNING_KEY: SecretKey = secretKeyFor(SignatureAlgorithm.HS256)
  val BEARER_TYPE = "Bearer"
  val BASIC_TYPE = "Basic"
  val AUTHORIZATION_METADATA_KEY: Metadata.Key[String] = Metadata.Key.of("Authorization", ASCII_STRING_MARSHALLER)
  val USER_CONTEXT_KEY: Key[String] = Context.key("userName")
  val CHANNEL_CONTEXT_KEY: Key[String] = Context.key("channelId")
  val USER_IP_KEY: Key[InetAddress] = Context.key("userIp")
}