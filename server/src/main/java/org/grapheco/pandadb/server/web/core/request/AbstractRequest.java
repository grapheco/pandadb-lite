package org.grapheco.pandadb.server.web.core.request;

import cn.hutool.core.net.URLDecoder;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.http.*;
import org.apache.log4j.Logger;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.db.KeyUtil;
import org.grapheco.pandadb.server.web.enums.OperationLogTypeEnum;
import org.grapheco.pandadb.server.web.model.operation.OperationLog;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.db.KeyUtil;
import org.grapheco.pandadb.server.web.model.operation.OperationLog;
import org.grapheco.pandadb.facade.GraphDatabaseService;
import org.grapheco.pandadb.facade.PandaTransaction;
import org.json.JSONObject;
import org.reflections.Reflections;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.db.KeyUtil;
import org.grapheco.pandadb.server.web.enums.OperationLogTypeEnum;
import org.grapheco.pandadb.server.web.model.operation.OperationLog;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.OPERATION_LOG_CATALOG;
import static org.grapheco.pandadb.server.web.core.request.RequestConstant.*;
import static org.grapheco.pandadb.server.web.enums.OperationLogTypeEnum.OTHER;

/**
 * @description: 抽象接口类，新增接口继承此类并实现方法即可
 * @author tmf
 * @Date 2024-09-23
 */
public abstract class AbstractRequest<T, R> {
    private static final ExecutorService OPERATION_LOG_POOL = Executors.newFixedThreadPool(10);

    private final Logger logger = Logger.getLogger(this.getClass());

    protected static Map<String, PandaTransaction> QUERY_MAP = null;

    protected static Map<String, Thread> QUERY_THREAD = null;

    protected static GraphDatabaseService DB = null;

    protected boolean recordOperationLog = false;

    protected String requestDesc = "默认描述";

    protected ChannelHandlerContext ctx;

    public static void init(Map<String, PandaTransaction> queryMap, Map<String, Thread> queryThread, GraphDatabaseService db) {
        if(QUERY_MAP == null) {
            QUERY_MAP = queryMap;
        }
        if(QUERY_THREAD == null) {
            QUERY_THREAD = queryThread;
        }
        if(DB == null) {
            DB = db;
        }
    }

    public static class Factory {
        private static final Map<String , AbstractRequest<?, ?>> requestMap = new HashMap<>();

        static {
            // 初始化扫描包并创建所有接口实例
            String requestPath = REQUEST_PACKAGE_PATH;
            Reflections reflections = new Reflections(requestPath);

            for (Class<? extends AbstractRequest> clazz : reflections.getSubTypesOf(AbstractRequest.class)) {
                BaseRequest request = clazz.getAnnotation(BaseRequest.class);
                if(request != null) {
                    // 注册
                    register(request, clazz);
                }
            }
        }

        private static void register(BaseRequest request, Class<?> clazz) {
            try {
                AbstractRequest<?,?> requestBean = (AbstractRequest<?, ?>) clazz.getDeclaredConstructor().newInstance();
                requestBean.recordOperationLog = request.recordOperationLog();
                requestBean.requestDesc = request.description();

                requestMap.put(getRequestMapKey(request.uri(), request.method().getValue()), requestBean);
            } catch (Exception e) {
                e.printStackTrace();
                throw new RuntimeException(e);
            }
        }

        // 根据uri获取对应接口实例
        public static AbstractRequest<?, ?> getRequestInstance(String uri, String method){
            return requestMap.get(getRequestMapKey(uri, method));
        }

        // key规则：uri + '.' + 请求方法
        private static String getRequestMapKey(String uri, String method){
            return uri + "." + method;
        }
    }

    public abstract Class<T> getRequestDataClass();

    public abstract ResultData<R> businessHandle(Map<String, String> requestRowData, T requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page);

    public void run(ChannelHandlerContext ctx, FullHttpRequest req, DBService dbService){
        this.ctx = ctx;
        final String uri = req.uri();
        logger.debug("======【开始-" + requestDesc + "】======");
        logger.debug("[Request Uri]: " + uri);
        logger.debug("[Request Method]: " + req.method());

        try {
            // 处理请求行参数
            Map<String, String> requestRowData = handleRequestRowParam(uri);

            // 请求体
            final String reqBodyStr = req.content().toString(StandardCharsets.UTF_8);

            // 记录操作日志，不抛出异常，不影响请求
            CompletableFuture.runAsync(
                () -> operationAspect(ctx,req, dbService, uri, reqBodyStr, requestRowData),
                OPERATION_LOG_POOL
            );

            // 将JSON转化为JavaBean
            final T requestData = pauseRequestData(reqBodyStr);

            // 获取分页信息
            boolean isPage = false;
            BasePage pageData = null;
            if(requestData != null){
                pageData = getPageData(reqBodyStr);
                if(pageData != null){
                    isPage = true;
                    if(pageData.getCurrentPage() < RequestConstant.MIN_CURRENT_PAGE || pageData.getPageSize() < RequestConstant.MIN_PAGE_SIZE){
                        throw new ServiceException("PageSize or CurrentPage Range Error!");
                    }
                }
            }

            // 业务处理
            ResultData<R> resultData = businessHandle(requestRowData, requestData, req, dbService, isPage, pageData);

            // 响应返回, 可子类重写覆盖
            responseHandle(resultData, ctx, HttpResponseStatus.OK);
        }catch (Exception e){
            // 出现业务问题返回200和业务错误信息
            logger.error(e.getMessage(), e);
            if(e instanceof ServiceException){
                responseHandle(ResultData.fail(e.getMessage()), ctx, HttpResponseStatus.OK);
            }

            // 出现其他问题返回500
            else {
                responseHandle(ResultData.fail("Server Error！", HttpResponseStatus.INTERNAL_SERVER_ERROR), ctx, HttpResponseStatus.INTERNAL_SERVER_ERROR);
            }
        }

        logger.debug("======【结束-" + requestDesc + "】======");
    }

    public void responseHandle(ResultData<R> resultData, ChannelHandlerContext ctx, HttpResponseStatus status){
        if(resultData == null){
            resultData = ResultData.success();
        }
        String ret = JSONUtil.toJsonStr(resultData);
        FullHttpResponse response = new DefaultFullHttpResponse(
                HttpVersion.HTTP_1_1,
                status,
                Unpooled.copiedBuffer(ret, StandardCharsets.UTF_8)
        );
        response.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=UTF-8");
        response.headers().set(HttpHeaderNames.CONTENT_LENGTH, response.content().readableBytes());
        response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
        response.headers().set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN, "*");

        // 处理跨域
        if(RequestConstant.HANDLE_CORS){
            HttpHeaders headers = response.headers();
            headers.set("Access-Control-Allow-Origin", "*"); // 允许所有源
            headers.set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS"); // 允许的HTTP方法
            headers.set("Access-Control-Allow-Headers", "Content-Type, Authorization"); // 允许的头部信息
            headers.set("Access-Control-Allow-Credentials", "true");
        }

        ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
    }

    private T pauseRequestData(String reqStr) {
        if(getRequestDataClass() == Void.class){
            return null;
        }

        if(StrUtil.isBlank(reqStr)){
            return null;
        }

        return JSONUtil.toBean(reqStr, getRequestDataClass());
    }

    private BasePage getPageData(String reqStr){
        return Optional.of(reqStr)
                .filter(StrUtil::isNotBlank)
                .map(JSONObject::new)
                .map(json -> {
                    Object pageSize = json.has(RequestConstant.PAGE_SIZE) ? json.get(RequestConstant.PAGE_SIZE) : null;
                    Object currentPage = json.has(RequestConstant.CURRENT_PAGE) ? json.get(RequestConstant.CURRENT_PAGE) : null;

                    if (pageSize != null && currentPage != null) {
                        BasePage page = new BasePage();
                        page.setPageSize(Integer.parseInt(pageSize.toString()));
                        page.setCurrentPage(Integer.parseInt(currentPage.toString()));

                        return page;
                    }

                    return null;
                })
                .orElse(null);
    }

    private void operationAspect(ChannelHandlerContext ctx, FullHttpRequest request, DBService dbService, String uri, String reqBodyStr, Map<String, String> requestRowData){
        // 捕捉异常不影响操作
        try {
            if (!recordOperationLog) return;

            OperationLog item = new OperationLog();
            String key = KeyUtil.createKey();
            item.setKey(key);

            // 用户名
            String userName = request.headers().get(RequestConstant.USER_NAME_HEADER);
            if(StrUtil.isBlank(userName)) userName = "unKnow-UserName";
            item.setUserName(userName);

            // 操作时间
            item.setOperationTime(String.valueOf(System.currentTimeMillis()));

            // 内容
            String reqRowStr = requestRowData != null ? requestRowData.toString() : "null";
            if (StrUtil.isBlank(reqBodyStr)) {
                reqBodyStr = "null";
            }

            String contentType = request.headers().get(HttpHeaderNames.CONTENT_TYPE);
            if(contentType != null && contentType.startsWith("multipart/form-data")){
                reqBodyStr = "multipart/form-data";
            }
            item.setOperationContent(
                    "【请求接口：" + uri + "】\n" +
                    "【请求体：" + reqBodyStr + "】\n" +
                    "【请求行：" + reqRowStr + "】"
            );

            // 操作类型
            item.setOperationType(OperationLogTypeEnum.OTHER.getValue());

            // 客户端IP
            String ipAddress = Optional.ofNullable((InetSocketAddress) ctx.channel().remoteAddress())
                    .map(address -> address.getAddress().getHostAddress())
                    .orElse("获取客户端IP失败");
            item.setIpAddress(ipAddress);

            // 持久化
            dbService.saveWithTimeSerial(OPERATION_LOG_CATALOG + OperationLogTypeEnum.OTHER.getValue(), key, item, Instant.now());
        }catch (Exception e){
            e.printStackTrace();
        }

    }

    private Map<String, String> handleRequestRowParam(String uriString) throws URISyntaxException {
        URI uri = new URI(uriString);

        String queryString = uri.getQuery();

        if(queryString != null){
            Map<String, String> result = new HashMap<>();
            String[] pairs = queryString.split("&");

            for (String pair : pairs) {
                int idx = pair.indexOf("=");
                if (idx > 0) {
                    String key = URLDecoder.decode(pair.substring(0, idx), StandardCharsets.UTF_8);
                    String value = URLDecoder.decode(pair.substring(idx + 1), StandardCharsets.UTF_8);
                    result.put(key, value);
                } else {
                    result.put(URLDecoder.decode(pair, StandardCharsets.UTF_8), "");
                }
            }

            return result;
        }

        return null;
    }
}
