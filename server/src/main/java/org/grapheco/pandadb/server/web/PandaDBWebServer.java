package org.grapheco.pandadb.server.web;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.Unpooled;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.*;
import io.netty.handler.codec.http.multipart.Attribute;
import io.netty.handler.codec.http.multipart.FileUpload;
import io.netty.handler.codec.http.multipart.HttpPostMultipartRequestDecoder;
import io.netty.handler.codec.http.multipart.InterfaceHttpData;
import io.netty.handler.logging.LogLevel;
import io.netty.handler.logging.LoggingHandler;
import io.netty.handler.stream.ChunkedFile;
import io.netty.handler.stream.ChunkedWriteHandler;
import io.netty.util.CharsetUtil;
import org.apache.log4j.Logger;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.db.DBServiceImpl;
import org.grapheco.pandadb.server.web.core.quartz.QuartzUtil;
import org.grapheco.pandadb.server.web.core.request.AbstractRequest;
import org.grapheco.pandadb.server.web.core.request.RequestConstant;
import org.grapheco.pandadb.server.web.core.task.TaskUtil;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.db.DBServiceImpl;
import org.grapheco.pandadb.server.web.core.quartz.QuartzUtil;
import org.grapheco.pandadb.server.web.core.request.AbstractRequest;
import org.grapheco.pandadb.server.web.core.task.TaskUtil;
import org.grapheco.pandadb.PandaInstanceContext;
import org.grapheco.pandadb.facade.GraphDatabaseService;
import org.grapheco.pandadb.facade.PandaTransaction;
import org.grapheco.pandadb.facade.SystemFacade;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.db.DBServiceImpl;
import org.grapheco.pandadb.server.web.core.quartz.QuartzUtil;
import org.grapheco.pandadb.server.web.core.request.AbstractRequest;
import org.grapheco.pandadb.server.web.core.request.RequestConstant;
import org.grapheco.pandadb.server.web.core.task.TaskUtil;

import java.io.File;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * @Author renhao
 * @Description:
 * @Data 2024/9/10 13:38
 * @Modified By:
 */
public class PandaDBWebServer {
    private GraphDatabaseService db = SystemFacade.getOrStartDBService("default");
    private int port;
    private String webPath;

    private Logger logger = Logger.getLogger(this.getClass());
    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private Map<String, PandaTransaction> queryMap = new ConcurrentHashMap<>();
    private Map<String, Thread> queryThread = new ConcurrentHashMap<>();

    public PandaDBWebServer(int port, String webPath) {
        this.port = port;
        this.webPath = webPath;
    }

    public void start() throws Exception {
        bossGroup = new NioEventLoopGroup(1);
        workerGroup = new NioEventLoopGroup();

        // init db
        DBService dbService = new DBServiceImpl(db, queryMap, queryThread);

        // init task
        TaskUtil.init(dbService);

        // init quartzTask
        QuartzUtil.init(dbService);

        // init request
        AbstractRequest.init(queryMap, queryThread, db);

        try{
            ServerBootstrap b = new ServerBootstrap();
            b.group(bossGroup, workerGroup)
                    .channel(NioServerSocketChannel.class)
                    .handler(new LoggingHandler(LogLevel.TRACE))
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel ch) throws Exception {
                            ch.pipeline().addLast(new HttpServerCodec());
                            ch.pipeline().addLast(new HttpObjectAggregator(1048576000));
                            ch.pipeline().addLast(new ChunkedWriteHandler());
                            ch.pipeline().addLast(new SimpleChannelInboundHandler<FullHttpRequest>() {
                                @Override
                                protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest req) throws Exception {
                                    // handle OPTIONS request
                                    if (handleCOROptionsRequest(ctx,req)) {
                                        return;
                                    }

                                    // request row
                                    String uri = req.uri();
                                    int index = uri.indexOf('?');
                                    if(index!=-1){
                                        uri = uri.substring(0,index);
                                    }
                                    if(uri.equals("close")){
                                        String queryId  = req.content().toString(CharsetUtil.UTF_8);
                                        logger.debug("close query ID " + queryId);
                                        Thread th = queryThread.get(queryId);
                                        if(th!=null) th.stop(); else logger.debug("query ID " + queryId + "Has been closed");
                                        String responseContent = queryId + "has been closed";
                                        FullHttpResponse response = new DefaultFullHttpResponse(
                                                HttpVersion.HTTP_1_1, HttpResponseStatus.OK,
                                                Unpooled.copiedBuffer(responseContent, CharsetUtil.UTF_8)
                                        );
                                        response.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=UTF-8");
                                        response.headers().set(HttpHeaderNames.CONTENT_LENGTH, response.content().readableBytes());
                                        response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
                                        response.headers().set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN, "*");
                                    }
                                    if(uri.equals("/file")){
                                        PandaInstanceContext.setPandaHome(System.getProperty("user.dir") + "/Unstructured");
                                        String contentType = req.headers().get(HttpHeaderNames.CONTENT_TYPE);

                                        // upload file
                                        if(contentType != null && contentType.startsWith("multipart/form-data")){
                                            HttpPostMultipartRequestDecoder decoder = new HttpPostMultipartRequestDecoder(req);
                                            File uploadDir = null;
                                            List<FileUpload> fileUploads = new ArrayList<>();
                                            try{
                                                List<InterfaceHttpData> data = decoder.getBodyHttpDatas();
                                                for (InterfaceHttpData d : data) {
                                                    if (d instanceof Attribute) {
                                                        Attribute attr = (Attribute) d;
                                                        if (attr.getName().equals("uploadDir")) {
                                                            String dirPath = attr.getValue();
                                                            uploadDir = new File(PandaInstanceContext.getPandaHome() + "/" + dirPath);
                                                            if (!uploadDir.exists()) {
                                                                uploadDir.mkdirs();
                                                            }
                                                        }
                                                    } else if (d instanceof FileUpload) {
                                                        fileUploads.add((FileUpload) d);
                                                    }
                                                }

                                                for (FileUpload fileUpload : fileUploads) {
                                                    if (fileUpload.isCompleted()) {
                                                        if(uploadDir==null){
                                                            uploadDir = new File(PandaInstanceContext.getPandaHome());
                                                        }
                                                        File file = new File(uploadDir, fileUpload.getFilename());
                                                        fileUpload.renameTo(file);
                                                        String responseContent = "File " + fileUpload.getFilename() + " uploaded successfully to " + file.getAbsolutePath() + "!";
                                                        FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK, Unpooled.copiedBuffer(responseContent, Charset.forName("UTF-8")));
                                                        response.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=UTF-8");
                                                        response.headers().set(HttpHeaderNames.CONTENT_LENGTH, response.content().readableBytes());
                                                        response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
                                                        response.headers().set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN, "*");
                                                        ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
                                                    }
                                                }


                                            } catch (Exception e){
                                                String responseContent = "Error during file upload: " + e.getMessage();
                                                FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.INTERNAL_SERVER_ERROR, Unpooled.copiedBuffer(responseContent, Charset.forName("UTF-8")));
                                                response.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=UTF-8");
                                                response.headers().set(HttpHeaderNames.CONTENT_LENGTH, response.content().readableBytes());
                                                response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
                                                response.headers().set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN, "*");
                                                ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
                                            } finally {
                                                decoder.destroy();
                                            }
                                        }
                                        else if (contentType != null && contentType.equals("text/plain")) {
                                            String folderName = req.content().toString(Charset.forName("UTF-8"));
                                            File directory = new File(PandaInstanceContext.getPandaHome() + "/" + folderName);

                                            String responseContent;
                                            if (!directory.exists() && directory.mkdirs()) {
                                                responseContent = "Folder '" + folderName + "' created successfully!";
                                            } else if (directory.exists()) {
                                                responseContent = "Folder '" + folderName + "' already exists.";
                                            } else {
                                                responseContent = "Failed to create folder '" + folderName + "'.";
                                            }

                                            FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK, Unpooled.copiedBuffer(responseContent, Charset.forName("UTF-8")));
                                            response.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=UTF-8");
                                            response.headers().set(HttpHeaderNames.CONTENT_LENGTH, response.content().readableBytes());
                                            response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
                                            response.headers().set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN, "*");
                                            ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
                                        }
                                        else {
                                            String responseContent = "Unsupported content type!";
                                            FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.BAD_REQUEST, Unpooled.copiedBuffer(responseContent, Charset.forName("UTF-8")));
                                            response.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=UTF-8");
                                            response.headers().set(HttpHeaderNames.CONTENT_LENGTH, response.content().readableBytes());
                                            response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
                                            response.headers().set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN, "*");
                                            ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
                                        }
                                    }
                                    if (HttpUtil.is100ContinueExpected(req)) {
                                        ctx.write(new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.CONTINUE));
                                    }

                                    // factory get request instance
                                    Optional.ofNullable(AbstractRequest.Factory.getRequestInstance(uri, req.method().toString()))
                                            .ifPresent(instance ->
                                                    instance.run(ctx, req, dbService)
                                            );

                                    File file = new File(webPath, uri.equals("/") ? "index.html" : uri);
                                    if (file.exists() && !file.isDirectory()) {
                                        String contentType = getContentType(file.getName());
                                        DefaultHttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
                                        response.headers().set(HttpHeaderNames.CONTENT_TYPE, contentType);
                                        response.headers().set(HttpHeaderNames.CONTENT_LENGTH, file.length());

                                        ctx.write(response);
                                        ctx.write(new ChunkedFile(file));
                                        ctx.writeAndFlush(LastHttpContent.EMPTY_LAST_CONTENT).addListener(ChannelFutureListener.CLOSE);
                                    } else {
                                        FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.NOT_FOUND);
                                        response.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=UTF-8");
                                        String content = "404 Not Found";
                                        response.content().writeBytes(content.getBytes(StandardCharsets.UTF_8));
                                        response.headers().set(HttpHeaderNames.CONTENT_LENGTH, response.content().readableBytes());

                                        ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
                                    }
                                }
                            });
                        }

                    })
                    .option(ChannelOption.SO_BACKLOG, 128)
                    .childOption(ChannelOption.SO_KEEPALIVE, Boolean.TRUE);

            Channel ch = b.bind(port).sync().channel();
            logger.info("Open your web browser and navigate to http://0.0.0.0:"+port+"/");
            ch.closeFuture().sync();
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        } finally {
            stop();
        }
    }

    public void stop(){
        if (bossGroup != null) {
            bossGroup.shutdownGracefully();
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
        }
    }

    private String getContentType(String fileName){
        String extension = fileName.substring(fileName.lastIndexOf('.') + 1).toLowerCase();
        switch (extension){
            case "html": return "text/html; charset=UTF-8";
            case "htm": return "text/html; charset=UTF-8";
            case "css" : return "text/css; charset=UTF-8";
            case "js" : return "application/javascript; charset=UTF-8";
            case "png": return "image/png";
            case "jpg": return "image/jpeg";
            case "jpeg": return "image/jpeg";
            case "gif" : return "image/gif";
            case "ico" : return "image/x-icon";
            default: return "application/octet-stream";
        }
    }

    private boolean handleCOROptionsRequest(ChannelHandlerContext ctx, FullHttpRequest req){
        if(RequestConstant.HANDLE_CORS && req.method() == HttpMethod.OPTIONS){
            // create response result
            FullHttpResponse response = new DefaultFullHttpResponse(
                    HttpVersion.HTTP_1_1, HttpResponseStatus.OK);

            // set CORS headers
            HttpHeaders headers = response.headers();
            headers.set("Access-Control-Allow-Origin", "*");
            headers.set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
            headers.set("Access-Control-Allow-Headers", "Content-Type, Authorization");
            headers.set("Access-Control-Allow-Credentials", "true");
            ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);

            return true;
        }

        return false;
    }

}
