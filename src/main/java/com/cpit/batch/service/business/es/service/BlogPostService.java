package com.cpit.batch.service.business.es.service;

import com.cpit.batch.service.business.es.data.BlogPost;
import com.cpit.batch.service.business.es.repository.BlogPostRepository;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

@Service
public class BlogPostService {

    @Autowired
    private BlogPostRepository blogPostRepository;

    public BlogPost savePost(BlogPost post) {
        return this.blogPostRepository.save(post);
    }

    public BlogPost findById(String id) {
        return  blogPostRepository.findById(id).orElse(null);
    }

    public Iterable<BlogPost> findAllPosts() {
        return blogPostRepository.findAll();
    }
}
