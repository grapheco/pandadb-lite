package org.grapheco.pandadb.server.web.request.databackup;

import cn.hutool.core.io.FileUtil;
import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.quartz.QuartzUtil;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.quartz.QuartzUtil;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.quartz.QuartzUtil;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;

import java.io.File;
import java.util.Map;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.DATA_BACKUP_CATALOG;
import static org.grapheco.pandadb.server.web.constant.DataBackupConstant.ALLOW_DEL_STATUS;
import static org.grapheco.pandadb.server.web.constant.DataBackupConstant.DEFAULT_DATA_BACKUP_SAVE_PATH;

/**
 * @author tmf
 * @description:
 * @date 2024-09-26
 */
@BaseRequest(
        uri = "/dataBackup",
        method = BaseHttpType.DELETE,
        description = "删除手动数据备份"
)
public class DelDataBackupRequest extends AbstractRequest<BaseKeyDTO, Void> {
    @Override
    public Class<BaseKeyDTO> getRequestDataClass() {
        return BaseKeyDTO.class;
    }

    @Override
    public ResultData<Void> businessHandle(Map<String, String> requestRowData, BaseKeyDTO requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        // 获取查询的key
        final String key = requestBodyData.getKey();

        DataBackup item = dbService.get(DATA_BACKUP_CATALOG, key, DataBackup.class);

        if(item == null) {
            return ResultData.fail("备份任务不存在");
        }

        if (!ALLOW_DEL_STATUS.contains(item.getStatus())) {
            throw new ServiceException("备份任务正在运行,禁止删除!");
        }

        // 删除
        dbService.delete(DATA_BACKUP_CATALOG, key);

        // 关闭对应定时任务
        QuartzUtil.deleteJob(key);

        // 删除备份文件
        String savePath = DEFAULT_DATA_BACKUP_SAVE_PATH + File.separator + key;
        FileUtil.del(savePath);

        return ResultData.success();
    }
}
