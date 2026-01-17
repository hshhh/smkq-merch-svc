package com.cpit.batch.service.business.es.callback;

import java.util.List;

/**
 * 重试回调接口
 * @author huangshihao
 */
public interface RetryCallBack {
    void onRetry(List<String> docIdList, String errorMessage);
}
