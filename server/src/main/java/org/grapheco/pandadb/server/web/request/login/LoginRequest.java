package org.grapheco.pandadb.server.web.request.login;

import cn.hutool.core.util.StrUtil;
import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.db.KeyUtil;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.Loginlog.LoginLog;
import org.grapheco.pandadb.server.web.model.login.LoginDTO;

import java.net.InetSocketAddress;
import java.util.Map;
import java.util.Optional;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.LOGIN_LOG_CATALOG;
import static org.grapheco.pandadb.server.web.enums.LoginTypeEnum.LOGIN;

/**
 * @author tmf
 * @description:
 * @date 2024-11-06
 */
@BaseRequest(
        uri = "/login",
        method = BaseHttpType.POST,
        description = "登录校验"
)
public class LoginRequest extends AbstractRequest<LoginDTO, Void> {
    @Override
    public Class<LoginDTO> getRequestDataClass() {
        return LoginDTO.class;
    }

    @Override
    public ResultData<Void> businessHandle(Map<String, String> requestRowData, LoginDTO requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        final String password = requestBodyData.getPassword();
        final String userName = requestBodyData.getUserName();

        if(StrUtil.isBlank(password) || StrUtil.isBlank(userName)) {
            return ResultData.fail("账号或密码不能为空");
        }

        if(!dbService.validateUser(password, userName)) {
            return ResultData.fail("账号或密码错误");
        }

        // 记录登录日志，异常抛出不处理
        saveLoginLog(dbService, userName);

        return ResultData.success();
    }

    private void saveLoginLog(DBService dbService, String userName) {
        try {
            LoginLog loginLog = new LoginLog();
            String key = KeyUtil.createKey();
            loginLog.setKey(key);
            loginLog.setUserName(userName);
            loginLog.setType(LOGIN.getType());
            loginLog.setTime(String.valueOf(System.currentTimeMillis()));
            String ipAddress = Optional.ofNullable((InetSocketAddress) ctx.channel().remoteAddress())
                    .map(address -> address.getAddress().getHostAddress())
                    .orElse("获取客户端IP失败");
            loginLog.setAddressIp(ipAddress);
            dbService.save(LOGIN_LOG_CATALOG, key,loginLog);
        }catch (Exception e) {
            e.printStackTrace();
        }

    }
}
