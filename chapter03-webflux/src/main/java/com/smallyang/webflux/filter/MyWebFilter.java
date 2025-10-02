package com.smallyang.webflux.filter;

import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

/**
 * 程式資訊摘要: AFAP<P>
 * 程式內容說明: <P>
 * 程式修改紀錄:<P>
 *
 * @author Eric Yang
 * @version 1.0
 * @date 2025/6/23 下午 02:39
 */
@Component
public class MyWebFilter implements WebFilter {
    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        ServerHttpRequest request = exchange.getRequest();
        ServerHttpResponse response = exchange.getResponse();

        System.out.println("請求處理放行到目標方法之前...");
        Mono<Void> filter = chain.filter(exchange); //放行
        // Mono<Void> filter是異步執行，所以不是目標方法執行之後，這個執行完全不花時間


        //流一旦經過某個操作就會變成新流，所以filter doOnError後就不一樣了，新流會媒人訂閱，要注意返回的是哪個
        Mono<Void> voidMono = filter.doOnError(err -> {
                    System.out.println("目標方法異常以後...");
                    System.out.println("異常原因：" + err.getMessage());
                }) // 目標方法發生異常後做事
                .doFinally(signalType -> {
                    System.out.println("目標方法執行以後...");
                });// 目標方法執行之後
        //上面執行不花時間。
        return voidMono; //看清楚返回的是誰 ！！！
        // 這邊目標方法訂閱voidMono這個流，再向上一直返回到原始流
    }
}
