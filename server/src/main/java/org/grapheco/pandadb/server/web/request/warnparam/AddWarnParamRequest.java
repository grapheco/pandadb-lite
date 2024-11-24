package org.grapheco.pandadb.server.web.request.warnparam;

import cn.hutool.core.lang.Validator;
import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.warnparam.WarnParam;

import java.util.Map;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.WARN_PARAM_CATALOG;
import static org.grapheco.pandadb.server.web.enums.WarnSendTypeEnum.EMAIL;
import static org.grapheco.pandadb.server.web.request.warnparam.GetWarnParamSelectRequest.WARN_LEVEL_TYPE_LIST;

/**
 * @author tmf
 * @description:
 * @date 2024-09-27
 */
@BaseRequest(
        uri = "/warnParam",
        method = BaseHttpType.POST,
        description = "新增告警阈值"
)
public class AddWarnParamRequest extends AbstractRequest<WarnParam, Void> {
    @Override
    public Class<WarnParam> getRequestDataClass() {
        return WarnParam.class;
    }

    @Override
    public ResultData<Void> businessHandle(Map<String, String> requestRowData, WarnParam requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        // key = 告警项_告警地址_发送方式
        String key = requestBodyData.getWarnOption() + "_" + requestBodyData.getWarnPath() + "_" + requestBodyData.getSendType();

        // 校验是否已经存在配置
        if (dbService.get(WARN_PARAM_CATALOG, key) != null) {
            return ResultData.fail("已存在相同配置 告警项+告警地址+发送方式");
        }

        // 校验格式
        if (EMAIL.getValue().equals(requestBodyData.getSendType()) && !Validator.isEmail(requestBodyData.getWarnPath())) {
            return ResultData.fail("邮件地址格式不正确");
        }

        // 校验告警级别
        validateWarnLevel(requestBodyData);

        // 存储
        long currentTime = System.currentTimeMillis();
        requestBodyData.setKey(key);
        requestBodyData.setCreateTime(currentTime);
        requestBodyData.setUpdateTime(currentTime);
        dbService.save(WARN_PARAM_CATALOG, key, requestBodyData);

        return ResultData.success();
    }

    public static void validateWarnLevel(WarnParam requestBodyData){
        boolean flag = false;
        String warnLevel = requestBodyData.getWarnLevel();
        for (BaseEnumVO baseEnumVO : WARN_LEVEL_TYPE_LIST) {
            String value = baseEnumVO.getValue();
            if (warnLevel.equals(value)) {
                flag = true;
                break;
            }
        }
        if (!flag) {
            throw new ServiceException("告警级别不在枚举中");
        }
    }
}
