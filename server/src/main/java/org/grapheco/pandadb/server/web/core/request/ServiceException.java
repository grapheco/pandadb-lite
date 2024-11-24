package org.grapheco.pandadb.server.web.core.request;

/**
 * @author tmf
 * @description:
 * @date 2024-09-27
 */
public class ServiceException extends RuntimeException {
    public ServiceException(String message) {
        super(message);
    }

    public ServiceException(String message, Throwable cause) {
        super(message, cause);
    }

    public ServiceException(Throwable cause) {
        super(cause);
    }

    protected ServiceException(String message, Throwable cause, boolean enableSuppression, boolean writableStackTrace) {
        super(message, cause, enableSuppression, writableStackTrace);
    }

    public ResultData<Void> response(){
        return ResultData.fail(getMessage());
    }
}
