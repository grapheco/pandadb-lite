package org.grapheco.pandadb

import io.grpc.Metadata
import io.grpc.Context
import io.grpc.Context.Key
import io.grpc.Metadata.ASCII_STRING_MARSHALLER

object AuthConstants {
  val JWT_SIGNING_KEY = "L8hHXsaQOUjk5rg7YPGv4eL36anlCrkMz8CJ0i/8E/0="
  val BEARER_TYPE = "Bearer"

  val AUTHORIZATION_METADATA_KEY = Metadata.Key.of("Authorization", ASCII_STRING_MARSHALLER)
  val CLIENT_ID_CONTEXT_KEY: Key[String] = Context.key("clientId")
}
