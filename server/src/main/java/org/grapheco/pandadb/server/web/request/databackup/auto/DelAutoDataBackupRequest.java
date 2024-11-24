package org.grapheco.pandadb.server.web.request.databackup.auto;

import cn.hutool.core.util.StrUtil;
import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.quartz.QuartzUtil;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.databackup.AutoDataBackup;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.quartz.QuartzUtil;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.databackup.AutoDataBackup;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.quartz.QuartzUtil;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.databackup.AutoDataBackup;

import java.util.Map;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.DATABASE_AUTO_BACKUP_CATALOG;

/**
 * @author tmf
 * @description:
 * @date 2024-09-26
 */
@BaseRequest(
        uri = "/dataBackup/auto",
        method = BaseHttpType.DELETE,
        description = "删除手动数据备份"
)
public class DelAutoDataBackupRequest extends AbstractRequest<BaseKeyDTO, Void> {
    @Override
    public Class<BaseKeyDTO> getRequestDataClass() {
        return BaseKeyDTO.class;
    }

    @Override
    public ResultData<Void> businessHandle(Map<String, String> requestRowData, BaseKeyDTO requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        // 获取查询的key
        final String key = requestBodyData.getKey();
        if(StrUtil.isBlank(key)) throw new ServiceException("Key不能为空");

        AutoDataBackup item = dbService.get(DATABASE_AUTO_BACKUP_CATALOG, key, AutoDataBackup.class);

        if(item == null) {
            return ResultData.fail("自动备份任务不存在");
        }

        // 删除
        dbService.delete(DATABASE_AUTO_BACKUP_CATALOG, key);

        // 关闭对应定时任务
        QuartzUtil.deleteJob(key);

        return ResultData.success();
    }
}
