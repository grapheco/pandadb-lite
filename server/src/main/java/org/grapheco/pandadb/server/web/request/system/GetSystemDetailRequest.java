package org.grapheco.pandadb.server.web.request.system;

import cn.hutool.core.collection.ListUtil;
import cn.hutool.core.util.StrUtil;
import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.common.DiskVO;
import org.grapheco.pandadb.server.web.model.system.SystemDetail;
import org.grapheco.pandadb.server.web.model.system.SystemDetailDTO;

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
        uri = "/system/detail",
        method = BaseHttpType.POST,
        description = "获取系统节点运行情况"
)
public class GetSystemDetailRequest extends AbstractRequest<SystemDetailDTO, SystemDetail> {
    @Override
    public Class<SystemDetailDTO> getRequestDataClass() {
        return SystemDetailDTO.class;
    }

    @Override
    public ResultData<SystemDetail> businessHandle(Map<String, String> requestRowData, SystemDetailDTO requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        if(requestBodyData == null){
            return ResultData.fail("节点不能为空");
        }

        final String nodeIpKey = requestBodyData.getNodeIp();

        // 获取节点信息
        String ip = nodeIpKey.split("_")[0];
        Object exist = dbService.get(SYSTEM_NODE_CATALOG, ip);
        if(exist == null){
            return ResultData.fail("节点不存在");
        }

        // 获取系统状态
        final String status = dbService.get(SYSTEM_STATUS_CATALOG, nodeIpKey, String.class);

        // 获取系统运行时间
        final Long runTime = dbService.get(SYSTEM_RUNTIME_CATALOG, nodeIpKey, Long.class);

        // 查询磁盘占用率
        final DiskVO diskVO = dbService.get(SYSTEM_DISK_CATALOG, nodeIpKey, DiskVO.class);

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

        // 查询CPU利用率
        List<BaseGrapVO> cpuList = Optional.ofNullable(dbService.getWithTimeSerial(SYSTEM_CPU_CATALOG, nodeIpKey, beginTime, endTime))
                .map(dataArray -> Arrays.stream(dataArray)
                        .map(item -> new BaseGrapVO(String.valueOf(item._1.toEpochMilli()), item._2().toString()))
                        .sorted(Comparator.comparingLong(item -> Long.parseLong(item.getX())))
                        .collect(Collectors.toList())
                ).orElse(ListUtil.empty());

        // 查询内存利用率
        List<BaseGrapVO> memoryList = Optional.ofNullable(dbService.getWithTimeSerial(SYSTEM_MEMORY_CATALOG, nodeIpKey, beginTime, endTime))
                .map(dataArray -> Arrays.stream(dataArray)
                        .map(item -> new BaseGrapVO(String.valueOf(item._1.toEpochMilli()), item._2().toString()))
                        .sorted(Comparator.comparingLong(item -> Long.parseLong(item.getX())))
                        .collect(Collectors.toList())
                ).orElse(ListUtil.empty());

        // 封装返回体
        SystemDetail result = new SystemDetail();
        result.setNodeIp(ip);
        result.setNodeStatus(status);
        result.setRunTime(runTime.toString());
        result.setCupUsageData(cpuList);
        result.setMemoryUsageData(memoryList);
        result.setDiskUsage(diskVO);

        return ResultData.success(result);
    }
}
