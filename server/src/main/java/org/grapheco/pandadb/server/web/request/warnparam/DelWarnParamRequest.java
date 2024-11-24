package org.grapheco.pandadb.server.web.request.warnparam;

import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.task.TaskUtil;
import org.grapheco.pandadb.server.web.core.db.DBService;

import java.util.Map;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.WARN_PARAM_CATALOG;

/**
 * @author tmf
 * @description:
 * @date 2024-09-24
 */
@BaseRequest(
        uri = "/warnParam",
        method = BaseHttpType.DELETE,
        description = "删除告警阈值配置"
)
public class DelWarnParamRequest extends AbstractRequest<BaseKeyDTO, Void> {

    @Override
    public Class<BaseKeyDTO> getRequestDataClass() {
        return BaseKeyDTO.class;
    }

    @Override
    public ResultData<Void> businessHandle(Map<String, String> requestRowData, BaseKeyDTO requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        // 获取查询的key
        final String queryKey = requestBodyData.getKey();

        // 判断是否存在key
        if (dbService.get(WARN_PARAM_CATALOG, queryKey) == null) {
            return ResultData.fail("告警配置不存在");
        }

        // 调用删除key
        dbService.delete(WARN_PARAM_CATALOG, queryKey);

        // 关闭对应定时任务
        TaskUtil.removeTask(WARN_PARAM_CATALOG + "_" + queryKey, true);

        return ResultData.success();
    }

}
