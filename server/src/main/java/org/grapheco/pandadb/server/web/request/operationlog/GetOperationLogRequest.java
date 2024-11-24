package org.grapheco.pandadb.server.web.request.operationlog;

import cn.hutool.core.collection.CollectionUtil;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.operation.OperationLog;
import org.grapheco.pandadb.server.web.model.operation.OperationLogDTO;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.operation.OperationLog;
import org.grapheco.pandadb.server.web.model.operation.OperationLogDTO;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.operation.OperationLog;
import org.grapheco.pandadb.server.web.model.operation.OperationLogDTO;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.OPERATION_LOG_CATALOG;
import static org.grapheco.pandadb.server.web.request.operationlog.GetOperationTypeRequest.OPERATION_TYPE_LIST;

/**
 * @author tmf
 * @description:
 * @date 2024-09-27
 */
@BaseRequest(
        uri = "/operationLog",
        method = BaseHttpType.POST,
        description = "分页查询操作日志",
        recordOperationLog = false
)
public class GetOperationLogRequest extends AbstractRequest<OperationLogDTO, List<OperationLog>> {

    private static final ExecutorService SEARCH_POOL = Executors.newFixedThreadPool(10);
    @Override
    public Class<OperationLogDTO> getRequestDataClass() {
        return OperationLogDTO.class;
    }

    @Override
    public ResultData<List<OperationLog>> businessHandle(Map<String, String> requestRowData, OperationLogDTO requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        String type;
        String startTime;
        String endTime;
        String userName;

        if(requestBodyData != null){
            type = requestBodyData.getOperationType();
            startTime = requestBodyData.getStartTime();
            endTime = requestBodyData.getEndTime();
            userName = requestBodyData.getUserName();
        } else {
            type = "";
            startTime = "";
            endTime = "";
            userName = "";
        }

        final Instant beginTimeIns = StrUtil.isBlank(startTime) ? Instant.MIN : Instant.ofEpochMilli(Long.parseLong(startTime));
        final Instant endTimeIns = StrUtil.isBlank(endTime) ? Instant.MAX : Instant.ofEpochMilli(Long.parseLong(endTime));
        List<OperationLog> resultList = new CopyOnWriteArrayList<>();

        long start2 = System.currentTimeMillis();
        // 如果有类型
        if(StrUtil.isNotBlank(type)) {
            String catalog = OPERATION_LOG_CATALOG + type;
            resultList.addAll(getSingleTypeList(catalog, beginTimeIns, endTimeIns, dbService, userName));
        }
        else {
            // 如果没有类型, 多线程查多个类型
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (BaseEnumVO baseEnumVO : GetOperationTypeRequest.OPERATION_TYPE_LIST) {
                String catalog = OPERATION_LOG_CATALOG + baseEnumVO.getValue();

                futures.add(CompletableFuture.runAsync(() -> {
                            long start = System.currentTimeMillis();
                            resultList.addAll(getSingleTypeList(catalog, beginTimeIns, endTimeIns, dbService, userName));
                            long end = System.currentTimeMillis();
                            System.out.println(catalog + ":" + (end - start));
                    },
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

    private List<OperationLog> getSingleTypeList(String catalog, Instant beginTimeIns, Instant endTimeIns, DBService dbService, String userName) {
        return dbService.getsWithTimeSerial(catalog, beginTimeIns, endTimeIns)
                .values()
                .stream()
                .map(item -> JSONUtil.toBean(String.valueOf(item[0]._2()), OperationLog.class))
                .filter(item -> StrUtil.isBlank(userName) || item.getUserName().contains(userName))
                .collect(Collectors.toList());
    }

    private List<OperationLog> listSort(List<OperationLog> list){
        if(CollectionUtil.isEmpty(list)){
            return list;
        }

         return list.stream()
                .sorted(Comparator.comparingLong(OperationLog::getOperationTimeAsLong).reversed())
                .collect(Collectors.toList());
    }

}
