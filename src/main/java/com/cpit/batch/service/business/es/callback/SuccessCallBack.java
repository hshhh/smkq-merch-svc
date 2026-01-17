package com.cpit.batch.service.business.es.callback;

import java.util.List;

/**
 * 成功回调接口
 * @author huangshihao
 */
public interface SuccessCallBack {
    void onSuccess(List<String> docId);
}
