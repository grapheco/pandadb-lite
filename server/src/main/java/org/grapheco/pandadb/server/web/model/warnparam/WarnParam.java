package org.grapheco.pandadb.server.web.model.warnparam;

import lombok.Data;
import lombok.EqualsAndHashCode;
import org.grapheco.pandadb.server.web.core.request.BaseKeyDTO;

/**
 * @author tmf
 * @description:
 * @date 2024-09-25
 */
@EqualsAndHashCode(callSuper = true)
@Data
public class WarnParam extends BaseKeyDTO {
    /**
     * 告警项
     */
    private String warnOption;

    /**
     * 阈值
     */
    private String threshold;

    /**
     * 告警地址
     */
    private String warnPath;

    /**
     * 发送方式
     */
    private String sendType;

    /**
     * 告警级别
     */
    private String warnLevel;

    /**
     * 状态 on启用/off未启用
     */
    private String status;

    /**
     * 频率ms
     */
    private long rate;

    /**
     * 告警内容
     */
    private String content;

    /**
     * 备注
     */
    private String remark;

    private long createTime;

    private long updateTime;
}
