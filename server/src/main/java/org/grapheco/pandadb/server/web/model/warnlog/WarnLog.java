package org.grapheco.pandadb.server.web.model.warnlog;

import lombok.Data;
import lombok.EqualsAndHashCode;
import org.grapheco.pandadb.server.web.core.request.BaseKeyDTO;

/**
 * @author tmf
 * @description:
 * @date 2024-09-23
 */
@EqualsAndHashCode(callSuper = true)
@Data
public class WarnLog extends BaseKeyDTO {
    /**
     * 告警时间
     */
    private String time;

    /**
     * 告警级别
     */
    private String level;

    /**
     * 告警内容
     */
    private String content;

    /**
     * 是否已发送 0未发送/1已发送
     */
    private Integer isSend;

    /**
     * 发送地址
     */
    private String sendPath;

    /**
     * 备注
     */
    private String remark;

    /**
     * 发送方式
     */
    private String sendType;

    public long getTimeAsLong(){
        return Long.parseLong(time);
    }
}
