package org.grapheco.pandadb.server.web.model.database;

import lombok.Data;
import org.grapheco.pandadb.server.web.core.request.BaseGrapVO;

import java.util.List;

/**
 * @author tmf
 * @description:
 * @date 2024-09-27
 */
@Data
public class DatabaseDetail {
    private String nodeIp;

    private String nodeStatus;

    private String runTime;

    private List<BaseGrapVO> readSpeedData;

    private List<BaseGrapVO> writeSpeedData;
}
