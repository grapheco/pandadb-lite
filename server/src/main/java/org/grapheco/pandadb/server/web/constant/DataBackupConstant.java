package org.grapheco.pandadb.server.web.constant;

import org.grapheco.pandadb.PandaInstanceContext;
import org.grapheco.pandadb.server.web.enums.DatabaseTaskStatusEnum;
import org.grapheco.pandadb.server.web.enums.DatabaseTaskStatusEnum;

import java.util.HashSet;
import java.util.Set;

import static org.grapheco.pandadb.server.web.enums.DatabaseTaskStatusEnum.*;

/**
 * @author tmf
 * @description:
 * @date 2024-10-18
 */
public class DataBackupConstant {

    /**
     * 备份文件保存的文件路径
     * 备份文件存储规则
     *   全局（缓存） /backup/overall-situation
     *   每一次备份任务 /backup/key
     */
    public static final String DEFAULT_DATA_BACKUP_SAVE_PATH = PandaInstanceContext.getPandaHome() + "/backup";

    /**
     * 默认全局备份的子文件夹
     */
    public static final String DEFAULT_DATA_BACKUP_OVERALL_SITUATION = "/overall-situation";

    /**
     * 运行修改的状态
     */
    public static Set<String> ALLOW_MOD_STATUS = new HashSet<>();

    /**
     * 运行删除的状态
     */
    public static Set<String> ALLOW_DEL_STATUS = new HashSet<>();

    static {
        ALLOW_MOD_STATUS.add(DatabaseTaskStatusEnum.WAIT.getValue());
        ALLOW_MOD_STATUS.add(DatabaseTaskStatusEnum.ERROR.getValue());
        ALLOW_MOD_STATUS.add(DatabaseTaskStatusEnum.TIMEOUT.getValue());
        ALLOW_MOD_STATUS.add(DatabaseTaskStatusEnum.RUNNING_STOP.getValue());

        ALLOW_DEL_STATUS.add(DatabaseTaskStatusEnum.WAIT.getValue());
        ALLOW_DEL_STATUS.add(DatabaseTaskStatusEnum.FINISH.getValue());
        ALLOW_DEL_STATUS.add(DatabaseTaskStatusEnum.ERROR.getValue());
        ALLOW_DEL_STATUS.add(DatabaseTaskStatusEnum.STOP.getValue());
        ALLOW_DEL_STATUS.add(DatabaseTaskStatusEnum.TIMEOUT.getValue());
        ALLOW_DEL_STATUS.add(DatabaseTaskStatusEnum.RUNNING_STOP.getValue());
    }
}
