package org.grapheco.pandadb.server.web.model.Loginlog;

import lombok.Data;
import lombok.EqualsAndHashCode;
import org.grapheco.pandadb.server.web.core.request.BaseKeyDTO;

/**
 * @author tmf
 * @description:
 * @date 2024-09-26
 */
@EqualsAndHashCode(callSuper = true)
@Data
public class LoginLog extends BaseKeyDTO {
    private String type;

    private String time;

    private String userName;

    private String addressIp;

    public long getTimeAsLong(){
        return Long.parseLong(time);
    }
}
