package com.cpit.batch.service.business.es.controller;

import com.cpit.batch.service.business.es.domain.vo.ResponseData;
import com.cpit.batch.service.business.es.data.BlogPost;
import com.cpit.batch.service.business.es.service.BlogPostService;
import com.cpit.batch.service.business.es.service.MerchantInfoService;
import com.cpit.batch.service.business.es.service.SyncManagerService;
import io.swagger.annotations.Api;
import io.swagger.annotations.ApiOperation;
import lombok.extern.log4j.Log4j2;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

import javax.validation.Valid;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

@Log4j2
@Api(tags = "blog post")
@RestController
@RequestMapping("/api/blogpost")
public class BlogPostController {

    @Autowired
    private BlogPostService blogPostService;

    @Autowired
    private MerchantInfoService merchantInfoService;

    @Autowired
    private SyncManagerService syncManagerService;


    @ApiOperation(value = "add blog post")
    @PostMapping("/save")
    public ResponseData save(@RequestBody BlogPost post) {

        BlogPost savePost = blogPostService.savePost(post);
        return ResponseData.success(savePost);
    }

    @ApiOperation(value = "get blog post by id")
    @GetMapping("/{id}")
    public ResponseData findById(@PathVariable String id) {

        BlogPost post = blogPostService.findById(id);
        return ResponseData.success(post);
    }

    @ApiOperation(value = "sync")
    @GetMapping("/sync")
    public ResponseData sync() {
        this.merchantInfoService.syncPartition();
        return ResponseData.success(null);
    }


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
