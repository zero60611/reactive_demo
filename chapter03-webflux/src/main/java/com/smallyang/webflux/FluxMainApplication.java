package com.smallyang.webflux;

import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.http.server.reactive.HttpHandler;
import org.springframework.http.server.reactive.ReactorHttpHandlerAdapter;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.http.server.reactive.ServerHttpResponse;
import reactor.core.publisher.Mono;
import reactor.netty.http.server.HttpServer;

import java.io.IOException;
import java.net.URI;

/**
 * 程式資訊摘要: AFAP<P>
 * 程式內容說明: <P>
 * 程式修改紀錄:<P>
 *
 * @author Eric Yang
 * @version 1.0
 * @date 2025/6/23 下午 02:40
 */
public class FluxMainApplication {

    // 用最原生的API來建立web服務器，包括接收請求及處理響應數據
    public static void aaa(String[] args) throws IOException {
        //快速自己編寫一個能處理請求的服務器

        //1、創建一個能處理Http請求的處理器。 參數：請求、響應； 返回值：Mono<Void>：代表處理完成的信號
        HttpHandler handler = (ServerHttpRequest request,
                               ServerHttpResponse response)->{
            URI uri = request.getURI();
            System.out.println(Thread.currentThread()+"請求進來："+uri);
            //編寫請求處理的業務,給瀏覽器寫一個內容 URL + "Hello~!"
//            response.getHeaders(); //獲取響應頭
//            response.getCookies(); //獲取Cookie
//            response.getStatusCode(); //獲取響應狀態碼；
//            response.bufferFactory(); //buffer工廠
//            response.writeWith() //把xxx寫出去
//            response.setComplete(); //響應結束

            //數據的發布者：Mono<DataBuffer>、Flux<DataBuffer>

            //創建 響應數據的 DataBuffer
            DataBufferFactory factory = response.bufferFactory();

            //數據Buffer
            DataBuffer buffer = factory.wrap(new String(uri.toString() + " ==> Hello!").getBytes());


            // 需要一個 DataBuffer 的發布者
            return response.writeWith(Mono.just(buffer));
        };

        //2、啟動一個服務器，監聽8080端口，接受數據，拿到數據交給 HttpHandler 進行請求處理
        ReactorHttpHandlerAdapter adapter = new ReactorHttpHandlerAdapter(handler);


        //3、啟動Netty服務器
        HttpServer.create()
                .host("localhost")
                .port(8080)
                .handle(adapter) //用指定的處理器處理請求
                .bindNow(); //現在就綁定

        System.out.println("服務器啟動完成....監聽8080，接受請求");
        System.in.read();
        System.out.println("服務器停止....");


    }
}
