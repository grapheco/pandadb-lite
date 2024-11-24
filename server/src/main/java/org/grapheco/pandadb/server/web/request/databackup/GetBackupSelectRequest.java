package org.grapheco.pandadb.server.web.request.databackup;

import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.enums.DataTaskTypeEnum;
import org.grapheco.pandadb.server.web.enums.DatabaseTaskStatusEnum;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.enums.DataTaskTypeEnum;
import org.grapheco.pandadb.server.web.enums.DatabaseTaskStatusEnum;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.enums.DataTaskTypeEnum;
import org.grapheco.pandadb.server.web.enums.DatabaseTaskStatusEnum;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * @author tmf
 * @description:
 * @date 2024-10-14
 */
@BaseRequest(
        uri = "/dataBackup/select",
        method = BaseHttpType.GET,
        description = "获取添加数据备份任务相关的下拉选择框列表"
)
public class GetBackupSelectRequest extends AbstractRequest<Void, Map<String, List<BaseEnumVO>>> {
    public static Map<String, List<BaseEnumVO>> RESULT = new HashMap<>();

    public static List<BaseEnumVO> DATA_BACKUP_TYPE = new ArrayList<>();

    public static List<BaseEnumVO> DATA_BACKUP_STATUS = new ArrayList<>();
     static {
        // 备份类型
         for (DataTaskTypeEnum item : DataTaskTypeEnum.values()) {
             DATA_BACKUP_TYPE.add(new BaseEnumVO(String.valueOf(item.getType()), item.getDesc()));
        }
        RESULT.put("type", DATA_BACKUP_TYPE);

         // 状态
        for (DatabaseTaskStatusEnum item : DatabaseTaskStatusEnum.values()) {
            DATA_BACKUP_STATUS.add(new BaseEnumVO(item.getValue(), item.getDescription()));
        }
        RESULT.put("status", DATA_BACKUP_STATUS);
    }

    @Override
    public Class<Void> getRequestDataClass() {
        return Void.class;
    }

    @Override
    public ResultData<Map<String, List<BaseEnumVO>>> businessHandle(Map<String, String> requestRowData, Void requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        return ResultData.success(RESULT);
    }
}
