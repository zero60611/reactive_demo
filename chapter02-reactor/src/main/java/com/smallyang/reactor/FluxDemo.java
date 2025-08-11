package com.smallyang.reactor;

import org.reactivestreams.Subscription;
import reactor.core.publisher.BaseSubscriber;
import reactor.core.publisher.Flux;
import reactor.core.publisher.SignalType;

import java.io.IOException;
import java.time.Duration;


/**
 * 程式資訊摘要: AFAP<P>
 * 程式內容說明: <P>
 * 程式修改紀錄:<P>
 *
 * @author Eric Yang
 * @version 1.0
 * @date 2025/6/23 上午 11:37
 */
public class FluxDemo {

    public static void main(String[] args) {
        FluxDemo.customSubscribe(args);
    }

    /**
     *
     * doOnXxx 會直接寫在發布者上   hookOn寫在訂閱者上
     *
     * subscribe  訂閱流： 沒訂閱之前 流什麼也不做
     *      流的元素開始，發生數據變化;
     *  響應式編程： 數據流 (Flux/Mono)+ 變化傳播(操作 map/filter)
     *
     * @param args
     */
    public static void customSubscribe(String[] args) {

        // y=kx+b
        // 發布者
        // onErrorXxx、 doOnXxxx
        // doOnXxx： 發生這個事件的時候產生一個回調，通知你(不能改變）；
        // onXxx： 發生這個事件後執行一個動作，可以改變元素、信號
        // AOP：普通通知(前置、後置、異常、返回) 環繞通知(ProcedingJoinPoint)
        Flux<String> flux = Flux.range(1, 10)
                .map(i -> {
                    System.out.println("流發布囉" + i);
                    if (i == 9) {
                        i = 10/(9-i);// 數學運算異常  // 感知異常結束
                        // 感知正常結束
                    }

                    return "哈哈:" + i;
                })
//                  .onErrorComplete();// 異常信號轉正常信號結束，把異常信號給吃掉轉正常信號
//                .onErrorContinue()// 錯誤後繼續處理啥的
                ;

        // flux僅代表發布者
//        flux.subscribe();// 流被訂閱; 預設訂閱
//        flux.subscribe(System.out::println);
//        flux.subscribe(v -> System.out.println("v = " + v)); // 指定訂閱規則: 正常消費者: 只消費正常元素
//        flux.subscribe(
//                v -> System.out.println("v = " + v),
//                throwable -> {// 感知異常結束
//                    System.out.println(throwable);
//                }
//        );

//        flux.subscribe(
//                v -> System.out.println("v = " + v),// 流元素消費
//                throwable -> {// 感知異常結束
//                    System.out.println(throwable);
//                },
//               ()-> System.out.println("流結束了")// 感知正常結束
//        );

        // 自己寫一個訂閱者
        // 流的生命週期鉤子可以傳播給訂閱者
        // a() {   訂閱者就是要調用你的一個方法，a方法調用b方法，b方法的正常或異常，a方法都能感知到
        //      data = b(); // b方法就是數據的發布者
        // }
        flux.subscribe(new BaseSubscriber<String>() {
            // 生命週期鉤子1： 訂閱關係綁定的時候觸發
            @Override
            protected void hookOnSubscribe(Subscription subscription) {
//                super.hookOnSubscribe(subscription);
                // 流被訂閱的時候觸發
                System.out.println("綁定了..." + subscription);

                // 找發布者要數據
//                request(1);// 要 1個數據，給上游傳入數據傳送一個信號
                // 因為發布者與訂閱者是背壓關係，只要沒人訂閱，發啥都沒用
                // 因此這一塊是request往上傳的，
                // 目前請求一個跟很多個效果一樣，都會觸發元素到達
                requestUnbounded();// 要無限數據，你發布者有多少數據就給我多少數據
            }

            @Override// 每個元素觸發 onNext
            protected void hookOnNext(String value) {// 每一條數據到達，就觸發hookOnNext
//                super.hookOnNext(value);
                System.out.println("數據到達，正在處理： " + value);
//                if (value.equals("哈哈:5")) {
//                    cancel();// 取消流
//                }
                // 如果不再去要數據，相當數據到達就結束了，因此要再去要
//                request(1);
            }

            // hookOnComplete、hookOnError 二選一執行
            @Override
            protected void hookOnComplete() {
                System.out.println("流正常結束了....");
//                super.hookOnComplete();
            }

            // hookOnComplete、hookOnError 二選一執行
            @Override
            protected void hookOnError(Throwable throwable) {
                System.out.println("流異常..." + throwable);
//                super.hookOnError(throwable);
            }

            @Override
            protected void hookOnCancel() {
                System.out.println("流被取消了...");
//                super.hookOnCancel();
            }

            @Override
            protected void hookFinally(SignalType type) {
                System.out.println("無論正常或異常，最終回調，一定會被執行");
//                super.hookFinally(type);
            }
        });
    }

    public void fluxMono(String[] args) {
//        System.out.println(1 / 0);           // 拋 ArithmeticException
//        System.out.println(1.0 / 0);         // 輸出 Infinity
//        System.out.println(0.0 / 0.0);       // 輸出 NaN
//        System.out.println(0 / 0);           // 拋 ArithmeticException

//        Flux.concat(Flux.just(1,2,3),Flux.just(7,8,9))
//                .subscribe(System.out::println);


//        Flux.range(1, 7)
////                .log() //日志   onNext(1~7)
//                .filter(i -> i > 3) //挑出>3的元素
////                .log() //onNext(4~7)
//                .map(i -> "haha-" + i)
//                .log()  // onNext(haha-4 ~ 7)
//                .subscribe(System.out::println);

        // 展示99乘法表
//        System.out.println("\n===== 99乘法表 =====");
//        FluxDemo demo = new FluxDemo();
//        demo.multiplicationTable();

        //今天： Flux、Mono、彈珠圖、事件感知API、每個操作都是操作的上個流的東西
    }


    /**
     * 響應式編程核心：**看懂文檔彈珠圖**；
     * 信號： 正常/異常（取消）
     * SignalType：
     *      SUBSCRIBE： 被訂閱
     *      REQUEST：  請求了N個元素
     *      CANCEL： 流被取消
     *      --以上是狀態，以下是事件，信號包含所有ONXXX，所謂的信號就是感知這些doOnxxx這些事件
     *      ON_SUBSCRIBE：在訂閱時候
     *      ON_NEXT： 在元素到達
     *      ON_ERROR： 在流錯誤
     *      ON_COMPLETE：在流正常完成時
     *      AFTER_TERMINATE：中斷以後
     *      CURRENT_CONTEXT：當前上下文
     *      ON_CONTEXT：感知上下文
     * <p>
     * doOnXxx API觸發時機
     *      1、doOnNext：每個數據（流的數據）到達的時候觸發
     *      2、doOnEach：每個元素（流的數據和信號）到達的時候觸發
     *      3、doOnRequest： 消費者請求流元素的時候
     *      4、doOnError：流發生錯誤
     *      5、doOnSubscribe: 流被訂閱的時候
     *      6、doOnTerminate： 發送取消/異常信號中斷了流
     *      7、doOnCancle： 流被取消
     *      8、doOnDiscard：流中元素被忽略的時候
     *
     * @param args
     */
    public void doOnXxxx(String[] args) {

        // 關鍵：doOnNext：表示流中某個元素到達以後觸發我一個回調
        // doOnXxx要感知某個流的事件，寫在這個流的後面，新流的前面
        Flux.just(1, 2, 3, 4, 5, 6, 7, 0, 5, 6)
                .doOnNext(integer -> System.out.println("元素到達：" + integer)) //元素到達得到時候觸發
                .doOnEach(integerSignal -> { //each封裝的詳細
                    System.out.println("doOnEach.." + integerSignal);
                })//1,2,3,4,5,6,7,0
                .map(integer -> 10 / integer) //10,5,3,
                .doOnError(throwable -> {
                    System.out.println("數據庫已經保存了異常：" + throwable.getMessage());
                })
                .map(integer -> 100 / integer)
                .doOnNext(integer -> System.out.println("元素到哈：" + integer))

                .subscribe(System.out::println);
    }


    //Mono<Integer>： 只有一個Integer
    //Flux<Integer>： 有很多Integer
    public void fluxDoOn(String[] args) throws IOException, InterruptedException {
//        Mono<Integer> just = Mono.just(1);
//
//        just.subscribe(System.out::println);

        //空流:  鏈式API中，下面的操作符，操作的是上面的流。
        // 事件感知API：當流發生什麽事的時候，觸發一個回調,系統調用提前定義好的鉤子函數（Hook【鉤子函數】）；doOnXxx；
        Flux<Integer> flux = Flux.range(1, 7)
                .delayElements(Duration.ofSeconds(1))
                .doOnComplete(() -> {// 流正常結束時可以去操作的事
                    System.out.println("流正常結束...");
                })
                .doOnCancel(() -> {
                    System.out.println("流已被取消...");
                })
                .doOnError(throwable -> {
                    // 消費者拿到元素炸掉，並不是流元素出錯，流與元素正常
                    System.out.println("流出錯..." + throwable);
                })
                .doOnNext(integer -> {
                    System.out.println("doOnNext..." + integer);
                }); //有一個信號：此時代表完成信號

        flux.subscribe(new BaseSubscriber<Integer>() {

            // 生命週期的鉤子1： 訂閱關係綁定的時候觸發
            @Override
            protected void hookOnSubscribe(Subscription subscription) {
                //  流被訂閱的時候觸發
                System.out.println("訂閱者和發布者綁定好了：" + subscription);
                // 觸發doOnNext
                request(1); //背壓
            }

            @Override
            protected void hookOnNext(Integer value) {
                // 持續不斷的要元素
                System.out.println("元素到達：" + value);
                if (value < 5) {
                    request(1);
                    if (value == 3) {
                        int i = 10 / 0; // 消費者拿到元素炸掉
                    }
                } else {
                    cancel();//取消訂閱
                }
                ; //繼續要元素
            }

            @Override
            protected void hookOnComplete() {
                System.out.println("數據流結束");
            }

            @Override
            protected void hookOnError(Throwable throwable) {
                System.out.println("數據流異常");
            }

            @Override
            protected void hookOnCancel() {
                System.out.println("數據流被取消");
            }

            @Override
            protected void hookFinally(SignalType type) {
                System.out.println("結束信號：" + type);
                // 正常、異常
//                try {
//                    //業務
//                }catch (Exception e){
//
//                }finally {
//                    //結束
//                }
            }
        });

        Thread.sleep(2000);


//        Flux<Integer> range = Flux.range(1, 7);


        System.in.read();
    }


    //測試Flux
    public void flux() throws IOException {
//        Mono: 0|1個元素的流
//        Flux: N個元素的流；  N>1
        //發布者發布數據流：源頭


        //1、多元素的流
        Flux<Integer> just = Flux.just(1, 2, 3, 4, 5); //


        //流不消費就沒用； 消費：訂閱
        just.subscribe(e -> System.out.println("e1 = " + e));
        //一個數據流可以有很多消費者
        just.subscribe(e -> System.out.println("e2 = " + e));

        //對於每個消費者來說流都是一樣的；  廣播模式；

        System.out.println("==========");
        //  可以定時生產自定義內容
        Flux<Long> flux = Flux.interval(Duration.ofSeconds(1));//每秒產生一個從0開始的遞增數字

        flux.subscribe(System.out::println);
        // 流很多操作是非同步的，主線程結束的話就完蛋了。因此這邊設定控制台輸入字符，主線程才結束的情境

        System.in.read();
    }

    /**
     * 使用Flux實現99乘法表
     * 使用Flux.range生成1-9的數字流
     * 對每個數字i，再生成1到i的數字流
     * 最後輸出乘法表達式
     */
    public void multiplicationTable() {
        Flux.range(1, 9)
                .flatMap(i ->
                        Flux.range(1, i)
                                .map(j -> j + " x " + i + " = " + (j * i))
                )
                .doOnNext(expression -> System.out.println(expression))
                .subscribe();
    }
}
