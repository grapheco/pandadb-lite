package org.grapheco.pandadb.server.web.request.loginlog;

import cn.hutool.core.collection.CollectionUtil;
import cn.hutool.core.util.StrUtil;
import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.Loginlog.LoginLog;
import org.grapheco.pandadb.server.web.model.Loginlog.LoginLogDTO;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.LOGIN_LOG_CATALOG;

/**
 * @author tmf
 * @description:
 * @date 2024-09-26
 */
@BaseRequest(
        uri = "/loginLog",
        method = BaseHttpType.POST,
        description = "分页查询登录日志"
)
public class LoginLogQueryRequest extends AbstractRequest<LoginLogDTO, List<LoginLog>> {

    @Override
    public Class<LoginLogDTO> getRequestDataClass() {
        return LoginLogDTO.class;
    }

    @Override
    public ResultData<List<LoginLog>> businessHandle(Map<String, String> requestRowData, LoginLogDTO requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        final String userName = Optional.ofNullable(requestBodyData)
                .map(LoginLogDTO::getUserName)
                .orElse("");

        Map<String, LoginLog> dataMap = dbService.gets(LOGIN_LOG_CATALOG, LoginLog.class);

        List<LoginLog> dataList = dataMap.keySet()
                .stream()
                .map(dataMap::get)
                .collect(Collectors.toList());

        // 筛选用户名
        if(StrUtil.isNotBlank(userName)) {
            List<LoginLog> result = dataList.stream()
                    .filter(item -> item.getUserName().contains(userName))
                    .collect(Collectors.toList());

            return ResultData.successPage(listSort(result), page.getPageSize(), page.getCurrentPage());
        }

        // 时间倒序并分页
        if(page != null) {
            return ResultData.successPage(listSort(dataList), page.getPageSize(), page.getCurrentPage());
        }
        return ResultData.success(listSort(dataList));
    }

    private List<LoginLog> listSort(List<LoginLog> list){
        if(CollectionUtil.isEmpty(list)){
            return list;
        }

        return list.stream()
                .sorted(Comparator.comparingLong(LoginLog::getTimeAsLong).reversed())
                .collect(Collectors.toList());
    }
}
