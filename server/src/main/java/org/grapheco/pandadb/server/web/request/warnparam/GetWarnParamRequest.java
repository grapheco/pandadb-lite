package org.grapheco.pandadb.server.web.request.warnparam;

import cn.hutool.core.collection.CollectionUtil;
import cn.hutool.core.collection.ListUtil;
import cn.hutool.core.util.StrUtil;
import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.warnparam.WarnParam;
import org.grapheco.pandadb.server.web.model.warnparam.WarnParamDTO;

import java.util.*;
import java.util.stream.Collectors;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.WARN_PARAM_CATALOG;

/**
 * @author tmf
 * @description:
 * @date 2024-09-24
 */
@BaseRequest(
        uri = "/warnParam/page",
        method = BaseHttpType.POST,
        description = "分页查询告警阈值"
)
public class GetWarnParamRequest extends AbstractRequest<WarnParamDTO, List<WarnParam>> {

    @Override
    public Class<WarnParamDTO> getRequestDataClass() {
        return WarnParamDTO.class;
    }

    @Override
    public ResultData<List<WarnParam>> businessHandle(Map<String, String> requestRowData, WarnParamDTO requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page){

        final String status = requestBodyData != null ? requestBodyData.getStatus() : null;
        final String warnOption = requestBodyData != null ? requestBodyData.getWarnOption() : null;

        // 获取并条件过滤
        List<WarnParam> filterList = Optional.ofNullable(dbService.gets(WARN_PARAM_CATALOG, WarnParam.class))
                .map(Map::values)
                .map(list -> list.stream()
                        .filter(item -> StrUtil.isBlank(status) || item.getStatus().equals(status))
                        .filter(item -> StrUtil.isBlank(warnOption) || item.getWarnOption().equals(warnOption))
                        .sorted(Comparator.comparingLong(WarnParam::getCreateTime))
                        .collect(Collectors.toList())
                )
                .orElse(ListUtil.empty());

        if(isPage){
            return ResultData.successPage(listSort(filterList), page.getPageSize(), page.getCurrentPage());
        }
        return ResultData.success(listSort(filterList));
    }

    private List<WarnParam> listSort(List<WarnParam> list){
        if(CollectionUtil.isEmpty(list)){
            return list;
        }

        return list.stream()
                .sorted(Comparator.comparingLong(WarnParam::getCreateTime).reversed())
                .collect(Collectors.toList());
    }
}
