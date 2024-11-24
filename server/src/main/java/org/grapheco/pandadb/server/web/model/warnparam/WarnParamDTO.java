package org.grapheco.pandadb.server.web.model.warnparam;

import lombok.Data;

/**
 * @author tmf
 * @description:
 * @date 2024-09-24
 */
@Data
public class WarnParamDTO {
    /**
     * 告警项
     */
    private String warnOption;

    /**
     * 状态 on启用/off未启用
     */
    private String status;

}
