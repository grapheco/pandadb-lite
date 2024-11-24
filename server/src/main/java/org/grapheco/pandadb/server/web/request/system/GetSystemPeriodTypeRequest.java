package org.grapheco.pandadb.server.web.request.system;

import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.enums.TimePeriodTypeEnum;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * @author tmf
 * @description:
 * @date 2024-09-27
 */

@BaseRequest(
        uri = "/system/period",
        method = BaseHttpType.GET,
        description = "获取图表时间段枚举"
)
public class GetSystemPeriodTypeRequest extends AbstractRequest<Void, List<BaseEnumVO>> {
    private static final List<BaseEnumVO> SYSTEM_PERIOD_TYPE_LIST = new ArrayList<>();

    static {
        for (TimePeriodTypeEnum item : TimePeriodTypeEnum.values()) {
            SYSTEM_PERIOD_TYPE_LIST.add(new BaseEnumVO(item.getValue(), item.getDescription()));
        }
    }
    @Override
    public Class<Void> getRequestDataClass() {
        return Void.class;
    }

    @Override
    public ResultData<List<BaseEnumVO>> businessHandle(Map<String, String> requestRowData, Void requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        return ResultData.success(SYSTEM_PERIOD_TYPE_LIST);
    }
}
