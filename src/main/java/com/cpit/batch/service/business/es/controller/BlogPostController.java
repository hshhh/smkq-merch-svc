package com.cpit.batch.service.business.es.controller;

import com.cpit.batch.service.business.es.domain.vo.ResponseData;
import com.cpit.batch.service.business.es.service.MerchantInfoService;
import com.cpit.batch.service.business.es.service.SyncManagerService;
import io.swagger.annotations.Api;
import io.swagger.annotations.ApiOperation;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@Slf4j
@Api(tags = "blog post")
@RestController
@RequestMapping("/api/blogpost")
public class BlogPostController {


    @Autowired
    private MerchantInfoService merchantInfoService;

    @Autowired
    private SyncManagerService syncManagerService;


    @ApiOperation(value = "hash 分区同步 多线程 重试哨兵")
    @GetMapping("/sync/start")
    public ResponseData syncByParallel() {
        this.merchantInfoService.rollingUpdate();
        return ResponseData.success(null);
    }

    @ApiOperation(value = "商户简表生成与同步")
    @GetMapping("/handle/sync/start")
    public ResponseData syncMerchByParallel() {
        this.merchantInfoService.handleMerchantInfo();
        return ResponseData.success(null);
    }

    @ApiOperation(value = "分区同步的进度")
    @GetMapping("/sync/progress")
    public ResponseData getProgress() {
        return ResponseData.success(syncManagerService.getStat());
    }

}
