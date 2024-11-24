package org.grapheco.pandadb.server.web.model.system;

import lombok.Data;
import org.grapheco.pandadb.server.web.core.request.BaseGrapVO;
import org.grapheco.pandadb.server.web.model.common.DiskVO;

import java.util.List;

/**
 * @author tmf
 * @description:
 * @date 2024-09-27
 */
@Data
public class SystemDetail {
    private String nodeIp;

    private String nodeStatus;

    private String runTime;

    private List<BaseGrapVO> memoryUsageData;

    private List<BaseGrapVO> cupUsageData;

    private DiskVO diskUsage;
}
