package com.cpit.batch.service.business.es.callback;

import java.util.List;

/**
 * 成功回调接口
 */
public interface SuccessCallBack {
    void onSuccess(List<String> docId);
}
