package org.grapheco.pandadb.server.web.request.operationlog;

import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.enums.OperationLogTypeEnum;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.enums.OperationLogTypeEnum;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.enums.OperationLogTypeEnum;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * @author tmf
 * @description:
 * @date 2024-09-27
 */
@BaseRequest(
        uri = "/operationTypeList",
        method = BaseHttpType.GET,
        description = "获取操作日志枚举类型"
)
public class GetOperationTypeRequest extends AbstractRequest<Void, List<BaseEnumVO>> {
    public static List<BaseEnumVO> OPERATION_TYPE_LIST = new ArrayList<>();

    static {
        for (OperationLogTypeEnum item : OperationLogTypeEnum.values()) {
            OPERATION_TYPE_LIST.add(new BaseEnumVO(item.getValue(), item.getDescription()));
        }
    }
    @Override
    public Class<Void> getRequestDataClass() {
        return Void.class;
    }

    @Override
    public ResultData<List<BaseEnumVO>> businessHandle(Map<String, String> requestRowData, Void requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        return ResultData.success(OPERATION_TYPE_LIST);
    }
}
