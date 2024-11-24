package org.grapheco.pandadb.server.web.request.system;

import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.enums.SystemStatusTypeEnum;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * @author tmf
 * @description:
 * @date 2024-09-27
 */

@BaseRequest(
        uri = "/systemStatusTypeList",
        method = BaseHttpType.GET,
        description = "获取系统节点状态枚举"
)
public class GetSystemStatusTypeRequest extends AbstractRequest<Void, List<BaseEnumVO>> {
    private static final List<BaseEnumVO> SYSTEM_STATUS_TYPE_LIST = new ArrayList<>();

    static {
        for (SystemStatusTypeEnum item : SystemStatusTypeEnum.values()) {
            SYSTEM_STATUS_TYPE_LIST.add(new BaseEnumVO(item.getValue(), item.getDescription()));
        }
    }
    @Override
    public Class<Void> getRequestDataClass() {
        return Void.class;
    }

    @Override
    public ResultData<List<BaseEnumVO>> businessHandle(Map<String, String> requestRowData, Void requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        return ResultData.success(SYSTEM_STATUS_TYPE_LIST);
    }
}
