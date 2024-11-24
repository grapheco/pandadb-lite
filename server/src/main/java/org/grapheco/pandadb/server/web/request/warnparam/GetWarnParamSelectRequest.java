package org.grapheco.pandadb.server.web.request.warnparam;

import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.enums.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.enums.TaskStatusTypeEnum;
import org.grapheco.pandadb.server.web.enums.WarnLevelTypeEnum;
import org.grapheco.pandadb.server.web.enums.WarnOptionEnum;
import org.grapheco.pandadb.server.web.enums.WarnSendTypeEnum;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * @author tmf
 * @description:
 * @date 2024-10-11
 */
@BaseRequest(
        uri = "/warnParam/select",
        method = BaseHttpType.GET,
        description = "获取添加告警阈值时相关的下拉选择框列表"
)
public class GetWarnParamSelectRequest extends AbstractRequest<Void, Map<String, List<BaseEnumVO>>> {
    public static List<BaseEnumVO> WARN_OPTION_LIST = new ArrayList<>();

    public static List<BaseEnumVO> WARN_SEND_TYPE_LIST = new ArrayList<>();

    public static List<BaseEnumVO> WARN_LEVEL_TYPE_LIST = new ArrayList<>();

    private static List<BaseEnumVO> WARN_PARAM_STATUS_TYPE_LIST = new ArrayList<>();

    public static Map<String, List<BaseEnumVO>> RESULT = new HashMap<>();
    static {
        // 告警项
        for (WarnOptionEnum item : WarnOptionEnum.values()) {
            WARN_OPTION_LIST.add(new BaseEnumVO(item.getValue(), item.getDescription()));
        }
        RESULT.put("warnOption", WARN_OPTION_LIST);

        // 发送方式
        for (WarnSendTypeEnum item : WarnSendTypeEnum.values()) {
            WARN_SEND_TYPE_LIST.add(new BaseEnumVO(item.getValue(), item.getDescription()));
        }
        RESULT.put("warnSendType", WARN_SEND_TYPE_LIST);

        // 告警级别
        for (WarnLevelTypeEnum item : WarnLevelTypeEnum.values()) {
            WARN_LEVEL_TYPE_LIST.add(new BaseEnumVO(item.getValue(), item.getDescription()));
        }
        RESULT.put("warnLevelType", WARN_LEVEL_TYPE_LIST);

        // 状态
        for (TaskStatusTypeEnum item : TaskStatusTypeEnum.values()) {
            WARN_PARAM_STATUS_TYPE_LIST.add(new BaseEnumVO(item.getValue(), item.getDescription()));
        }
        RESULT.put("warnParamStatus", WARN_PARAM_STATUS_TYPE_LIST);

    }

    @Override
    public Class<Void> getRequestDataClass() {
        return Void.class;
    }

    @Override
    public ResultData<Map<String, List<BaseEnumVO>>> businessHandle(Map<String, String> requestRowData, Void requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        return ResultData.success(RESULT);
    }
}
