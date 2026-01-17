package com.cpit.batch.service.business.es.service;



public interface MerchantInfoService {





    /**
     * 加工商户简表并同步至 ES
     */
    void handleMerchantInfo();

    /**
     * 滚动式更新
     */
    void rollingUpdate();

    /**
     * 校验数据一致性
     * @param indexName
     * @return
     */
    boolean verifySimple(String indexName);
}
