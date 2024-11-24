package org.grapheco.pandadb.server.web.request.system;

import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.SYSTEM_NODE_CATALOG;

/**
 * @author tmf
 * @description:
 * @date 2024-09-27
 */
@BaseRequest(
        uri = "/system/nodeList",
        method = BaseHttpType.GET,
        description = "获取系统节点列表"
)
public class GetSystemNodeListRequest extends AbstractRequest<Void, List<BaseEnumVO>> {
    @Override
    public Class<Void> getRequestDataClass() {
        return Void.class;
    }

    @Override
    public ResultData<List<BaseEnumVO>> businessHandle(Map<String, String> requestRowData, Void requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {

        List<BaseEnumVO> result = Optional.ofNullable(dbService.gets(SYSTEM_NODE_CATALOG, String.class))
                .map(item -> item.keySet().stream()
                        .map(key -> new BaseEnumVO(item.get(key), key))
                        .collect(Collectors.toList())
                )
                .orElse(new ArrayList<>());

        return ResultData.success(result);
    }
}
