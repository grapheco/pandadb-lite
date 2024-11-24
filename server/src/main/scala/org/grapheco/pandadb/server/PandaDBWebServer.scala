package org.grapheco.pandadb.server

import io.netty.bootstrap.ServerBootstrap
import io.netty.buffer.Unpooled
import io.netty.channel.{ChannelFuture, ChannelFutureListener, ChannelInitializer, ChannelOption, EventLoopGroup, SimpleChannelInboundHandler}
import io.netty.channel.nio.NioEventLoopGroup
import io.netty.channel.socket.SocketChannel
import io.netty.channel.socket.nio.NioServerSocketChannel
import io.netty.handler.codec.http._
import io.netty.handler.codec.http.multipart.{Attribute, FileUpload, HttpPostMultipartRequestDecoder}
import io.netty.handler.logging.{LogLevel, LoggingHandler}
import io.netty.handler.stream.{ChunkedFile, ChunkedWriteHandler}
import io.netty.util.CharsetUtil
import org.grapheco.lynx.LynxResult
import org.grapheco.pandadb.{GraphDataBaseBuilder, PandaInstanceContext}
import org.grapheco.pandadb.facade.{GraphDatabaseService, PandaTransaction, SystemFacade}
import org.grapheco.pandadb.util.Logging
import org.json.{JSONArray, JSONObject}

import java.io.File
import java.nio.charset.StandardCharsets
import scala.collection.concurrent.TrieMap

/**
 * @Author renhao
 * @Description:
 * @Data 2024/7/29 16:33
 * @Modified By:
 */
class PandaDBWebServer(port: Int, webPath: String) extends Logging{

  private var bossGroup: EventLoopGroup = _
  private var workerGroup: EventLoopGroup = _
  private val queryMap = new TrieMap[String,PandaTransaction]()
  private val queryThread = new TrieMap[String, Thread]()

  def start(): Unit = {
    bossGroup = new NioEventLoopGroup(1)
    workerGroup = new NioEventLoopGroup()

    try {
      val b = new ServerBootstrap()
      b.group(bossGroup, workerGroup)
        .channel(classOf[NioServerSocketChannel])
        .handler(new LoggingHandler(LogLevel.TRACE))
        .childHandler(new ChannelInitializer[SocketChannel] {
          override def initChannel(ch: SocketChannel): Unit = {
            ch.pipeline().addLast(new HttpServerCodec())
            ch.pipeline().addLast(new HttpObjectAggregator(1048576000))
            ch.pipeline().addLast(new ChunkedWriteHandler())
            ch.pipeline().addLast(new SimpleChannelInboundHandler[FullHttpRequest] {
              override def channelRead0(ctx: io.netty.channel.ChannelHandlerContext, req: FullHttpRequest): Unit = {
                val db: GraphDatabaseService = SystemFacade.getOrStartDBService("default")
                val uri = req.uri()
                if(uri=="/query"){

                  val reqStr = req.content().toString(CharsetUtil.UTF_8)
                  logger.debug("web query and queryId "+ reqStr)
                  val jo = new JSONObject(reqStr)
                  val cypher = jo.getString("query")
                  val queryId = jo.getString("queryId")
                  logger.debug("execute query "+cypher)
                  logger.debug("open transaction" + queryId)
                  var responseContent: String = "Processed: " + cypher + "closed"
                  val tx = db.beginTransaction()
                  queryMap.put(queryId, tx)
                  val thread = new Thread(() =>{
                    try{
                      var lynxResult: LynxResult = null
                      cypher.split(";").foreach(c => lynxResult = tx.executeQuery(c))
                      val jsonIter: Iterator[JSONObject] = PandaDBServerUtil.lynxResultToJson(lynxResult)
                      val jsonArray = new JSONArray()
                      jsonIter.take(1000).foreach(jsonArray.put(_))
                      val resultJson = new JSONObject()
                      resultJson.put("query",cypher)
                      resultJson.put("queryId", queryId)
                      resultJson.put("response", jsonArray)
                      responseContent = resultJson.toString
                      tx.commit()
                    }catch {
                      case e: Exception => {
                        val resultJson = new JSONObject()
                        resultJson.put("query",cypher)
                        resultJson.put("queryId", queryId)
                        val message = if(e.getMessage==null) e.getCause.getMessage else e.getMessage
                        resultJson.put("error", message)
                        responseContent = resultJson.toString
                        tx.rollback()
                        throw e
                      }
                    }
                  })
                  thread.start()
                  thread.join()
                  tx.close()
                  queryMap.remove(queryId)
                  queryThread.remove(queryId)
                  val response: FullHttpResponse = new DefaultFullHttpResponse(
                    HttpVersion.HTTP_1_1, HttpResponseStatus.OK,
                    Unpooled.copiedBuffer(responseContent, CharsetUtil.UTF_8)
                  )
                  response.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=UTF-8")
                  response.headers().set(HttpHeaderNames.CONTENT_LENGTH, response.content().readableBytes())
                  response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE)
                  response.headers().set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN, "*")

                  ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE)
                }
                if(uri=="/close"){
                  val queryId = req.content().toString(CharsetUtil.UTF_8)
                  logger.debug("close query ID " + queryId)
                  val th: Option[Thread] = queryThread.get(queryId)
                  if(th.nonEmpty) th.get.stop() else logger.debug("query ID " + queryId + "Has been closed")
                  val responseContent: String =  s"${queryId} has been closed"
                  val response: FullHttpResponse = new DefaultFullHttpResponse(
                    HttpVersion.HTTP_1_1, HttpResponseStatus.OK,
                    Unpooled.copiedBuffer(responseContent, CharsetUtil.UTF_8)
                  )
                  response.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=UTF-8")
                  response.headers().set(HttpHeaderNames.CONTENT_LENGTH, response.content().readableBytes())
                  response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE)
                  response.headers().set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN, "*")
                }
                if(uri == "/file"){
                  val contentType = req.headers().get(HttpHeaderNames.CONTENT_TYPE)

                  // upload file
                  if(contentType != null && contentType.startsWith("multipart/form-data")){
                    val decoder = new HttpPostMultipartRequestDecoder(req)
                    var uploadDir: Option[File] = None
                    var fileUploads = List[FileUpload]()

                    try{
                      val data = decoder.getBodyHttpDatas
                      data.forEach {
                        case attr: Attribute =>
                          if(attr.getName == "uploadDir"){
                            val dirPath = attr.getValue
                            uploadDir = Some(new File(s"${PandaInstanceContext.getPandaHome}/$dirPath"))
                            if (!uploadDir.get.exists()) {
                              uploadDir.get.mkdirs()
                            }
                          }
                        case fileUpload: FileUpload =>
                          fileUploads = fileUpload :: fileUploads
                        case _ =>
                      }
                      fileUploads.foreach { fileUpload =>
                        if(fileUpload.isCompleted){
                          val file = new File(uploadDir.getOrElse(new File(PandaInstanceContext.getPandaHome)), fileUpload.getFilename)
                          fileUpload.renameTo(file)
                          val responseContent = s"File ${fileUpload.getFilename} uploaded successfully to ${file.getAbsolutePath}!"
                          val response = new DefaultFullHttpResponse(
                            HttpVersion.HTTP_1_1, HttpResponseStatus.OK,
                            Unpooled.copiedBuffer(responseContent, CharsetUtil.UTF_8)
                          )
                          response.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=UTF-8")
                          response.headers().set(HttpHeaderNames.CONTENT_LENGTH, response.content().readableBytes())
                          response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE)
                          response.headers().set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN, "*")
                          ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE)
                        }
                      }
                    } catch {
                      case e: Exception =>
                        val responseContent = s"Error during file upload: ${e.getMessage}"
                        val response = new DefaultFullHttpResponse(
                          HttpVersion.HTTP_1_1, HttpResponseStatus.INTERNAL_SERVER_ERROR,
                          Unpooled.copiedBuffer(responseContent, CharsetUtil.UTF_8)
                        )
                        response.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=UTF-8")
                        response.headers().set(HttpHeaderNames.CONTENT_LENGTH, response.content().readableBytes())
                        response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE)
                        response.headers().set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN, "*")
                        ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE)
                    } finally {
                      decoder.destroy()
                    }
                  }
                  else if(contentType != null && contentType.equals("text/plain")){
                    val folderName = req.content().toString(CharsetUtil.UTF_8)
                    val directory = new File(s"${PandaInstanceContext.getPandaHome}/$folderName")

                    val responseContent = if (!directory.exists() && directory.mkdirs()) {
                      s"Folder '$folderName' created successfully!"
                    } else if (directory.exists()) {
                      s"Folder '$folderName' already exists."
                    } else {
                      s"Failed to create folder '$folderName'."
                    }

                    val response = new DefaultFullHttpResponse(
                      HttpVersion.HTTP_1_1, HttpResponseStatus.OK,
                      Unpooled.copiedBuffer(responseContent, CharsetUtil.UTF_8)
                    )
                    response.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=UTF-8")
                    response.headers().set(HttpHeaderNames.CONTENT_LENGTH, response.content().readableBytes())
                    response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE)
                    response.headers().set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN, "*")
                    ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE)
                  }
                  else {
                    val responseContent = "Unsupported content type!"
                    val response = new DefaultFullHttpResponse(
                      HttpVersion.HTTP_1_1, HttpResponseStatus.BAD_REQUEST,
                      Unpooled.copiedBuffer(responseContent, CharsetUtil.UTF_8)
                    )
                    response.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=UTF-8")
                    response.headers().set(HttpHeaderNames.CONTENT_LENGTH, response.content().readableBytes())
                    response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE)
                    response.headers().set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN, "*")
                    ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE)
                  }
                }
                if (HttpUtil.is100ContinueExpected(req)) {
                  ctx.write(new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.CONTINUE))
                }
                val file = new File(webPath, if (uri == "/") "index.html" else uri)
                if (file.exists() && !file.isDirectory) {
                  val contentType = getContentType(file.getName)
                  val response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK)
                  response.headers().set(HttpHeaderNames.CONTENT_TYPE, contentType)
                  response.headers().set(HttpHeaderNames.CONTENT_LENGTH, file.length())

                  ctx.write(response)
                  ctx.write(new ChunkedFile(file))
                  ctx.writeAndFlush(LastHttpContent.EMPTY_LAST_CONTENT).addListener(io.netty.channel.ChannelFutureListener.CLOSE)
                } else {
                  val response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.NOT_FOUND)
                  response.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=UTF-8")
                  val content = "404 Not Found"
                  response.content().writeBytes(content.getBytes(StandardCharsets.UTF_8))
                  response.headers().set(HttpHeaderNames.CONTENT_LENGTH, response.content().readableBytes())

                  ctx.writeAndFlush(response).addListener(io.netty.channel.ChannelFutureListener.CLOSE)
                }
              }
            })
          }
        })
        .option(ChannelOption.SO_BACKLOG, Integer.valueOf(128))
        .childOption(ChannelOption.SO_KEEPALIVE, java.lang.Boolean.TRUE)
      val ch = b.bind(port).sync().channel()
      logger.info(s"Open your web browser and navigate to http://0.0.0.0:$port/")
      ch.closeFuture().sync()
    } finally {
      stop()
    }
  }

  def stop(): Unit = {
    if (bossGroup != null) {
      bossGroup.shutdownGracefully()
    }
    if (workerGroup != null) {
      workerGroup.shutdownGracefully()
    }
  }

  private def getContentType(fileName: String): String = {
    val extension = fileName.substring(fileName.lastIndexOf('.') + 1).toLowerCase
    extension match {
      case "html" | "htm" => "text/html; charset=UTF-8"
      case "css" => "text/css; charset=UTF-8"
      case "js" => "application/javascript; charset=UTF-8"
      case "png" => "image/png"
      case "jpg" | "jpeg" => "image/jpeg"
      case "gif" => "image/gif"
      case "ico" => "image/x-icon"
      case _ => "application/octet-stream"
    }
  }

}

object HttpServer {//todo move to test
  def main(args: Array[String]): Unit = {
    val port = 8080
    val db: GraphDatabaseService = GraphDataBaseBuilder.newEmbeddedDatabase("/Users/renhao/Downloads/graph.db")
    val server = new PandaDBWebServer(port, "/Users/renhao/IdeaProjects/pandadb-lite/server/src/main/resources/web")
    sys.addShutdownHook {
      db.close()
      server.stop()
    }
    server.start()
  }
}
