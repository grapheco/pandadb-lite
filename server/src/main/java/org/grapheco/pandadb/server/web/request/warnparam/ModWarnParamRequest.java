package org.grapheco.pandadb.server.web.request.warnparam;

import cn.hutool.core.lang.Validator;
import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.task.TaskUtil;
import org.grapheco.pandadb.server.web.model.warnparam.WarnParam;

import java.util.Map;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.WARN_PARAM_CATALOG;
import static org.grapheco.pandadb.server.web.enums.WarnSendTypeEnum.EMAIL;

/**
 * @author tmf
 * @description:
 * @date 2024-09-27
 */
@BaseRequest(
        uri = "/warnParam",
        method = BaseHttpType.PUT,
        description = "修改告警阈值"
)
public class ModWarnParamRequest extends AbstractRequest<WarnParam, Void> {
    @Override
    public Class<WarnParam> getRequestDataClass() {
        return WarnParam.class;
    }

    @Override
    public ResultData<Void> businessHandle(Map<String, String> requestRowData, WarnParam requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        // 校验格式
        if (EMAIL.getValue().equals(requestBodyData.getSendType()) && !Validator.isEmail(requestBodyData.getWarnPath())) {
            return ResultData.fail("邮件地址格式不正确");
        }

        // 校验告警级别格式
        AddWarnParamRequest.validateWarnLevel(requestBodyData);

        String key = requestBodyData.getKey();
        String taskKey = WARN_PARAM_CATALOG + "_" + key;
        // 重构key
        String keyNew = requestBodyData.getWarnOption() + "_" + requestBodyData.getWarnPath() + "_" + requestBodyData.getSendType();

        // key没变
        if(key.equals(keyNew)){
            // 校验是否存在配置
            if (dbService.get(WARN_PARAM_CATALOG, key) == null) {
                return ResultData.fail("告警配置不存在");
            }

            // 更新
            long currentTime = System.currentTimeMillis();
            requestBodyData.setUpdateTime(currentTime);
            dbService.save(WARN_PARAM_CATALOG, key, requestBodyData);

            // 关闭对应定时任务
            TaskUtil.removeTask(taskKey, true);

            return ResultData.success();
        }

        // key变了
        if (dbService.get(WARN_PARAM_CATALOG, keyNew) != null) {
            return ResultData.fail("已存在相同配置 告警项+告警地址+发送方式");
        }

        // 删除原配置
        dbService.delete(WARN_PARAM_CATALOG, key);
        TaskUtil.removeTask(taskKey, true);

        // 存储新配置
        long currentTime = System.currentTimeMillis();
        requestBodyData.setKey(keyNew);
        requestBodyData.setUpdateTime(currentTime);
        dbService.save(WARN_PARAM_CATALOG, keyNew, requestBodyData);

        return ResultData.success();
    }
}
