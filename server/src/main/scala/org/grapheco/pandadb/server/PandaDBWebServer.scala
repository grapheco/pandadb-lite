package org.grapheco.pandadb.server

import io.netty.bootstrap.ServerBootstrap
import io.netty.channel._
import io.netty.channel.nio.NioEventLoopGroup
import io.netty.channel.socket.SocketChannel
import io.netty.channel.socket.nio.NioServerSocketChannel
import io.netty.handler.codec.http._
import io.netty.buffer.Unpooled
import io.netty.handler.codec.http.cors.CorsConfig
import io.netty.handler.codec.http.cors.CorsConfigBuilder
import io.netty.handler.codec.http.cors.CorsHandler
import io.netty.util.CharsetUtil
import org.grapheco.pandadb.facade.GraphDatabaseService
import org.grapheco.pandadb.util.Logging
import org.json.{JSONArray, JSONObject}

import java.util.concurrent.atomic.AtomicReference

/**
 * @Author renhao
 * @Description:
 * @Data 2024/7/23 15:11
 * @Modified By:
 */

class PandaDBWebServer(bindPort: Int, db: GraphDatabaseService) extends Logging{
  private val _port: Int = bindPort
  private val bossGroup = new NioEventLoopGroup()
  private val workerGroup = new NioEventLoopGroup()
  private val serverChannelFuture = new AtomicReference[ChannelFuture]()

  def start(): Unit = {
    val corsConfig: CorsConfig = CorsConfigBuilder.forAnyOrigin().build()
    val bootstrap = new ServerBootstrap()
    bootstrap.group(bossGroup, workerGroup)
      .channel(classOf[NioServerSocketChannel])
      .childHandler(new ChannelInitializer[SocketChannel](){
        override def initChannel(ch: SocketChannel): Unit = {
          val pipeline: ChannelPipeline = ch.pipeline()
          pipeline.addLast(new HttpServerCodec())
          pipeline.addLast(new HttpObjectAggregator(1048576))
          pipeline.addLast(new CorsHandler(corsConfig))
          pipeline.addLast(new HttpServerHandler(db))
        }
      })

    val future = bootstrap.bind(_port).sync()
    serverChannelFuture.set(future)
    logger.info(s"PandaDB Web Server started and listening on port ${_port}")
  }

  def shutdown(): Unit = {
    if (serverChannelFuture.get() != null) {
      serverChannelFuture.get().channel().close().sync()
      bossGroup.shutdownGracefully()
      workerGroup.shutdownGracefully()
      logger.info("PandaDB Web Server shutdown")
    }
  }
}

class HttpServerHandler(db: GraphDatabaseService) extends SimpleChannelInboundHandler[FullHttpRequest] {
  override def channelRead0(ctx: ChannelHandlerContext, req: FullHttpRequest): Unit = {
    val cypher: String = req.content().toString(CharsetUtil.UTF_8)
    var responseContent: String = "Processed: " + cypher
    try{
      db.executeQuery(cypher, lynxResult=>{
        val jsonIter: Iterator[JSONObject] = PandaDBServerUtil.lynxResultToJson(lynxResult)
        val jsonArray = new JSONArray()
        jsonIter.take(500).foreach(jsonArray.put(_))
        val resultJson = new JSONObject()
        resultJson.put("query",cypher)
        resultJson.put("response", jsonArray)
        responseContent = resultJson.toString
      })
    }catch {
      case e: Exception => {
        val resultJson = new JSONObject()
        resultJson.put("query",cypher)
        resultJson.put("response", e.getMessage)
        responseContent = resultJson.toString
      }
    }



    val response: FullHttpResponse = new DefaultFullHttpResponse(
      HttpVersion.HTTP_1_1, HttpResponseStatus.OK,
      Unpooled.copiedBuffer(responseContent, CharsetUtil.UTF_8)
    )
    response.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=UTF-8")
    response.headers().set(HttpHeaderNames.CONTENT_LENGTH, response.content().readableBytes())
    response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE)

    ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE)
  }
}