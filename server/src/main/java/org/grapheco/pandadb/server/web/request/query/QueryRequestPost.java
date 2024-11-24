package org.grapheco.pandadb.server.web.request.query;

import cn.hutool.json.JSONUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.http.*;
import org.apache.log4j.Logger;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.lynx.LynxResult;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.query.QueryDTO;
import org.grapheco.pandadb.server.web.model.query.QueryResult;
import org.grapheco.pandadb.facade.PandaTransaction;
import org.json.JSONArray;
import scala.collection.immutable.HashMap;

import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.grapheco.pandadb.server.web.core.request.RequestConstant.HANDLE_CORS;

/**
 * @author tmf
 * @description:
 * @date 2024-11-20
 */
@BaseRequest(
        uri = "/query",
        method = BaseHttpType.POST,
        description = "执行查询操作",
        recordOperationLog = true
)
public class QueryRequestPost extends AbstractRequest<QueryDTO, QueryResult> {
    private Logger logger = Logger.getLogger(this.getClass());

    @Override
    public Class<QueryDTO> getRequestDataClass() {
        return QueryDTO.class;
    }

    @Override
    public ResultData<QueryResult> businessHandle(Map<String, String> requestRowData, QueryDTO requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        logger.debug("web query and queryId "+ requestBodyData);

        String cypher = requestBodyData.getQuery();
        String queryId = requestBodyData.getQueryId();
        logger.debug("execute query "+cypher);
        logger.debug("open transaction" + queryId);


        // TODO 更新仓库后不知道这个是什么
        PandaTransaction tx = DB.beginTransaction(null);

        QUERY_MAP.put(queryId, tx);

        QueryResult result = new QueryResult();
        result.setQuery(cypher);
        result.setQueryId(queryId);

        try {
            LynxResult lynxResult = null;
            for (String c : cypher.split(";")) {
                lynxResult = tx.executeQuery(c, new HashMap<>());
            }
            //Iterator<JSONObject> jsonIter = PandaDBServerUtil.lynxResultToJson(lynxResult);
            JSONArray jsonArray = new JSONArray();
            //jsonIter.forEachRemaining(jsonArray::put);
            result.setResponse(jsonArray);
            tx.commit();
        }catch (Exception e) {
            String message = e.getMessage() == null ? e.getCause().getMessage() : e.getMessage();
            result.setError(message);
            tx.rollback();
            throw new RuntimeException(e);
        }finally {
            tx.close();
            QUERY_MAP.remove(queryId);
            QUERY_THREAD.remove(queryId);
        }

        return ResultData.success(result);
    }

    @Override
    public void responseHandle(ResultData<QueryResult> resultData, ChannelHandlerContext ctx, HttpResponseStatus status) {
        QueryResult responseData = resultData.getResponse();
        String jsonStr = JSONUtil.toJsonStr(responseData);

        FullHttpResponse response = new DefaultFullHttpResponse(
            HttpVersion.HTTP_1_1,
            HttpResponseStatus.OK,
            Unpooled.copiedBuffer(jsonStr, StandardCharsets.UTF_8)
        );

        response.headers().set(HttpHeaderNames.CONTENT_TYPE, "text/plain; charset=UTF-8");
        response.headers().set(HttpHeaderNames.CONTENT_LENGTH, response.content().readableBytes());
        response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
        response.headers().set(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN, "*");

        // 处理跨域
        if(HANDLE_CORS){
            HttpHeaders headers = response.headers();
            headers.set("Access-Control-Allow-Origin", "*"); // 允许所有源
            headers.set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS"); // 允许的HTTP方法
            headers.set("Access-Control-Allow-Headers", "Content-Type, Authorization"); // 允许的头部信息
            headers.set("Access-Control-Allow-Credentials", "true");
        }

        ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
    }
}
