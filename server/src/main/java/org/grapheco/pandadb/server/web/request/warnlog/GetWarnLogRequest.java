package org.grapheco.pandadb.server.web.request.warnlog;

import cn.hutool.core.collection.CollectionUtil;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.warnlog.WarnLog;
import org.grapheco.pandadb.server.web.model.warnlog.WarnLogDTO;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.WARN_LOG_CATALOG;
import static org.grapheco.pandadb.server.web.request.warnparam.GetWarnParamSelectRequest.WARN_LEVEL_TYPE_LIST;

/**
 * @author tmf
 * @description:
 * @date 2024-09-23
 */

@BaseRequest(
        uri = "/warnLog",
        method = BaseHttpType.POST,
        description = "分页查询告警记录"
)
public class GetWarnLogRequest extends AbstractRequest<WarnLogDTO, List<WarnLog>> {

    private static final ExecutorService SEARCH_POOL = Executors.newFixedThreadPool(10);

    @Override
    public Class<WarnLogDTO> getRequestDataClass() {
        return WarnLogDTO.class;
    }

    @Override
    public ResultData<List<WarnLog>> businessHandle(Map<String, String> requestRowData, WarnLogDTO requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        String targetLevel = "";
        String startTime = "";
        String endTime = "";

        if(requestBodyData != null){
            targetLevel = requestBodyData.getWarnLevel();
            startTime = requestBodyData.getStartTime();
            endTime = requestBodyData.getEndTime();
        }

        final Instant beginTimeIns = StrUtil.isBlank(startTime) ? Instant.ofEpochMilli(0) : Instant.ofEpochMilli(Long.parseLong(startTime));
        final Instant endTimeIns = StrUtil.isBlank(endTime) ? Instant.MAX : Instant.ofEpochMilli(Long.parseLong(endTime));
        List<WarnLog> resultList = new CopyOnWriteArrayList<>();

        // 如果选择了告警级别
        if(StrUtil.isNotBlank(targetLevel)) {
            String catalog = WARN_LOG_CATALOG + targetLevel;
            resultList.addAll(getSingleTypeList(catalog, beginTimeIns, endTimeIns, dbService));
        }
        else {
            // 如果没有类型, 多线程查多个类型
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (BaseEnumVO baseEnumVO : WARN_LEVEL_TYPE_LIST) {
                String catalog = WARN_LOG_CATALOG + baseEnumVO.getValue();

                futures.add(CompletableFuture.runAsync(() ->
                    resultList.addAll(getSingleTypeList(catalog, beginTimeIns, endTimeIns, dbService)),
                    SEARCH_POOL
                ));
            }

            // 阻塞等待所有查询完成
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
        }

        // 时间倒叙并分页
        if(page != null) {
            return ResultData.successPage(listSort(resultList), page.getPageSize(), page.getCurrentPage());
        }
        return ResultData.success(listSort(resultList));
    }

    private List<WarnLog> getSingleTypeList(String catalog, Instant beginTime, Instant endTime, DBService dbService) {
        List<WarnLog> resultList = new CopyOnWriteArrayList<>();
        List<CompletableFuture<Void>> futures = new ArrayList<>();

        for (String key : dbService.getsWithTimeSerial(catalog, Instant.ofEpochMilli(0), Instant.MAX).keySet()) {
            futures.add(CompletableFuture.runAsync(() ->
                Optional.ofNullable(dbService.getWithTimeSerial(catalog, key, beginTime, endTime))
                        .map(datas -> Arrays.stream(datas)
                                    .map(item -> JSONUtil.toBean(String.valueOf(item._2()), WarnLog.class))
                                    .collect(Collectors.toList())
                        ).ifPresent(resultList::addAll)
            ,SEARCH_POOL));
        }

        // 阻塞等待所有查询完成
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

        return resultList;
    }

    private List<WarnLog> listSort(List<WarnLog> list){
        if(CollectionUtil.isEmpty(list)){
            return list;
        }

        return list.stream()
                .sorted(Comparator.comparingLong(WarnLog::getTimeAsLong).reversed())
                .collect(Collectors.toList());
    }
}
