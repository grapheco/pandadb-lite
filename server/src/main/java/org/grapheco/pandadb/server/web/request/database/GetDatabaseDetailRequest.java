package org.grapheco.pandadb.server.web.request.database;

import cn.hutool.core.collection.ListUtil;
import cn.hutool.core.util.StrUtil;
import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.database.DatabaseDetail;
import org.grapheco.pandadb.server.web.model.database.DatabaseDetailDTO;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.*;
import static org.grapheco.pandadb.server.web.enums.TimePeriodTypeEnum.*;

/**
 * @author tmf
 * @description:
 * @date 2024-09-27
 */
@BaseRequest(
        uri = "/database/detail",
        method = BaseHttpType.POST,
        description = "获取数据库节点运行情况"
)
public class GetDatabaseDetailRequest extends AbstractRequest<DatabaseDetailDTO, DatabaseDetail> {
    @Override
    public Class<DatabaseDetailDTO> getRequestDataClass() {
        return DatabaseDetailDTO.class;
    }

    @Override
    public ResultData<DatabaseDetail> businessHandle(Map<String, String> requestRowData, DatabaseDetailDTO requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        if(requestBodyData == null){
            return ResultData.fail("节点不能为空");
        }
        final String nodeIpKey = requestBodyData.getNodeIp();

        // 获取状态
        final String status = dbService.get(DATABASE_STATUS_CATALOG, nodeIpKey, String.class);

        // 获取运行时间
        final Long runTime = dbService.get(DATABASE_RUNTIME_CATALOG, nodeIpKey, Long.class);

        // 封装时间
        Instant endTime = Instant.now();;
        Instant beginTime = null;
        final String period = requestBodyData.getPeriod();
        if(StrUtil.isBlank(period) || NEAR_TEN_MINUTES.getValue().equals(period)){
            beginTime = endTime.minus(Duration.ofMinutes(10));
        }else if(NEAR_HALF_HOUR.getValue().equals(period)){
            beginTime = endTime.minus(Duration.ofMinutes(30));
        }else if(NEAR_ONE_HOUR.getValue().equals(period)){
            beginTime = endTime.minus(Duration.ofHours(1));
        }

        // 查询写入速率
        List<BaseGrapVO> writeList = Optional.ofNullable(dbService.getWithTimeSerial(DATABASE_WRITE_CATALOG, nodeIpKey, beginTime, endTime))
                .map(dataArray -> Arrays.stream(dataArray)
                        .map(item -> new BaseGrapVO(String.valueOf(item._1.toEpochMilli()), item._2().toString()))
                        .sorted(Comparator.comparingLong(item -> Long.parseLong(item.getX())))
                        .collect(Collectors.toList())
                ).orElse(ListUtil.empty());

        // 查询读取速率
        List<BaseGrapVO> readList = Optional.ofNullable(dbService.getWithTimeSerial(DATABASE_READ_CATALOG, nodeIpKey, beginTime, endTime))
                .map(dataArray -> Arrays.stream(dataArray)
                        .map(item -> new BaseGrapVO(String.valueOf(item._1.toEpochMilli()), item._2().toString()))
                        .sorted(Comparator.comparingLong(item -> Long.parseLong(item.getX())))
                        .collect(Collectors.toList())
                ).orElse(ListUtil.empty());

        // 封装返回体
        DatabaseDetail result = new DatabaseDetail();
        result.setNodeStatus(status);
        result.setRunTime(runTime.toString());
        result.setWriteSpeedData(writeList);
        result.setReadSpeedData(readList);

        return ResultData.success(result);
    }

}
