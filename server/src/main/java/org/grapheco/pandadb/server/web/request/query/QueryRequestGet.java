package org.grapheco.pandadb.server.web.request.query;

import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.query.QueryDTO;
import org.grapheco.pandadb.server.web.model.query.QueryResult;

import java.util.Map;

/**
 * @author tmf
 * @description:
 * @date 2024-11-20
 */
@BaseRequest(
        uri = "/query",
        method = BaseHttpType.GET,
        description = "执行查询操作"
)
public class QueryRequestGet extends AbstractRequest<QueryDTO, QueryResult> {

    @Override
    public Class<QueryDTO> getRequestDataClass() {
        return QueryDTO.class;
    }

    @Override
    public ResultData<QueryResult> businessHandle(Map<String, String> requestRowData, QueryDTO requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        return ResultData.success();
    }


}
