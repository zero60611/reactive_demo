package com.smallyang.r2dbc.controller;

import com.smallyang.r2dbc.entity.TAuthor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

/**
 * 程式資訊摘要: AFAP<P>
 * 程式內容說明: <P>
 * 程式修改紀錄:<P>
 *
 * @author Eric Yang
 * @version 1.0
 * @date 2025/6/23 下午 02:57
 */
@RestController
public class AuthorController {


    @GetMapping("/author")
    public Flux<TAuthor> getAllAuthor(){


        return null;
    }
}
