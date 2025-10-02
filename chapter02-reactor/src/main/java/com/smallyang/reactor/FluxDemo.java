package com.smallyang.reactor;

import org.reactivestreams.Subscription;
import reactor.core.Disposable;
import reactor.core.publisher.BaseSubscriber;
import reactor.core.publisher.Flux;
import reactor.core.publisher.FluxSink;
import reactor.core.publisher.SignalType;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;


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

    public static void main(String[] args) throws IOException {
        new FluxDemo().thread1();
        System.out.println("結束了");
        // request(N)：找發布者請求N次數據： 總共能得到 N*bufferSize個數據
        System.in.read();
    }

    public void thread() {
        // 響應式編程： 全異步、消息、事件回調

        // publishOn    改變發布者的線程
        // subscribeOn  改變訂閱者的線程
        // 流的發布、中間操作、預設使用當前線程
        Flux.range(1, 100)
//                .publishOn(Schedulers.immediate())// 在哪個線程池把這個流的數據和操作執行了
                .publishOn(Schedulers.parallel())// 單開一個thread
                .map(i -> i + 10)
                .log()
//                .subscribeOn()
                .subscribe();

        // forkJoin不是效率低的問題，主要是做其他任務使用

        // publishOn    ：改變發布者所在線程池
        // subscribeOn  ：改變訂閱者所在的線程池

        // 調度器：線程池
        Schedulers.immediate();//預設：無執行上下文，當前線程運行所有操作;
        Schedulers.single();// 使用固定的一個單線程
        Schedulers.boundedElastic();
        // 有界、彈性調度，不是無限擴充的線程池，線程池中有10*cpu核心個線程，
        // 隊列默認10萬，keepAliveTime = 60s

        Schedulers.parallel();

        // 自定義線程池
        Schedulers.fromExecutor(new ThreadPoolExecutor(
                4,
                8,
                60,
                TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(1000)
        ));
    }

    public void thread1() {
        Scheduler s = Schedulers.newParallel("parallel-scheduler", 4);

        // 流的每個操作產生新流， 產生新發布者
        final Flux<String> flux = Flux.range(1, 2)
                .map(i -> 10 + i)// 消費者的線程
                .log()
                .publishOn(s)
                .map(i -> "value " + i)
                .log();

        // 只要不指定線程池，預設發布者用的線程就是訂閱者的線程;
        // 消費者在新的線程訂閱了
        new Thread(() -> flux.subscribe(System.out::println)).start();
    }

    // handle：自定義處理流中元素處理規則
    public void handle() {
        Flux.range(1,10)
                // 跟map的差別在於，map裡面的元素型態都一致，handle裡面元素想要放啥就放啥
                .handle((value, sink) -> {
                    System.out.println("拿到的值" + value);
//                    String user = getFromCache(value);
                    sink.next("小羊:" + value);
//                    sink.next("迷你羊:" + value);// 同步方法一次只能調用一個，所以不能多個sink.next
                })
                .log()
                .subscribe();
    }

    private String getFromCache(Integer value) {
        return "AA";
    }

    // 比如寫在監聽器，觸發後會有非同步、多線程，就會觸發這邊
    // 異步狀態下
    public void create() {
//        Flux.create(fluxSink -> {
//            fluxSink.next("哈哈");
//        });

        Flux.create(fluxSink -> {
            MyListener listener = new MyListener(fluxSink);// 一旦監聽到用戶上限，傳入一個流
            for (int i = 0; i < 100; i++) {
                listener.online("用戶-" + i);
            }
        })
        .log()
        .subscribe();

    }

    //  監聽器允許你傳一個sink
    class MyListener {
        FluxSink<Object> sink;

        public MyListener(FluxSink<Object> sink) {
            this.sink = sink;
        }

        // 用戶登入。觸發online監聽
        public void online(Object userName) {
            System.out.println("用戶登陸了: " + userName);
            sink.next(userName);
        }
    }

    public void dispose() {
        // 發布者
        Flux<Integer> flux = Flux.range(1, 100)
                .delayElements(Duration.ofSeconds(1))
                .map(i -> i + 7)
                .log();

        // 訂閱者
        // 消費者是實現了 Disposable 可取消
        Disposable disposable = flux.subscribe(System.out::println);

        new Thread(() -> {
            try {
                Thread.sleep(10000);
                disposable.dispose();
            }catch (InterruptedException e) {

            }
        }).start();


    }

    // 編程方式創建序列
    // Sink： 接收器、水槽、通道
    // 大數據裡面有兩個概念：
    //  1. Source： 數據源   2. Sink：接收端
    public void generate() {
        // generate：給發布者與訂閱者之間用一個通道
//        Flux<Object> flux = Flux.generate(sink -> {
//                for (int i = 0; i < 100; i++) {
//                    sink.next("哈哈");// 傳遞數據;可能會拋出不受檢異常(不受檢異常是運行時異常，受檢異常是指編譯期間就噴錯的異常)
//                }
//        });

//        Flux<Object> flux = Flux.generate(
//                () -> 0 /*初始state值*/,// 也可以換成原子變量
//
//                (state, sink) -> {
//            // 0-10
//            if (state <= 10) {
//                sink.next(state);// 把元素傳出去
//            } else {
//                sink.complete();// 完成信號
//            }
//
//            if (state == 7) {
//                sink.error(new RuntimeException("我不喜歡777"));
//            }
//            return state + 1;// 坦回新的迭代值
//        });


        Flux<Object> flux = Flux.generate(
                AtomicLong::new /*初始state值*/,// 換成原子變量

                (state, sink) -> {
                    long i = state.getAndIncrement();

                    // 0-10
                    if (i <= 10) {
                        sink.next(state);// 把元素傳出去
                    } else {
                        sink.complete();// 完成信號
                    }

                    if (i == 7) {
                        sink.error(new RuntimeException("我不喜歡777"));
                    }
                    return state;// 坦回新的迭代值
                });

        flux
                .log()
                .doOnError(throwable -> System.out.println("throwable : " + throwable))
                .subscribe();
    }

    public void limit() {
        Flux.range(1, 1000)
                .buffer(5)// 這邊增加點變化
                // 限流觸發，看上游是怎麼限流獲取數據的，放到下面相當於流已經限過了 元素已經到手了 就看不出來
                .log()// log要放這邊才看得出變化，因為下面給上面信號 才知道要抓取多少個
                .limitRate(100)
                // 跟tcp/ip控制流原理是一樣的
                // 75%策略 預取策略： limitRate(100)
                // 第一次抓取100次數據，如果75%已經處理，繼續抓取75 % 元素
                .subscribe(
//                        new BaseSubscriber<Integer>() {
//                            @Override
//                            protected void hookOnSubscribe(Subscription subscription) {
//                                System.out.println("hookOnSubscribe : " + subscription);
//                                request(1);
//                            }
//
//                            @Override
//                            protected void hookOnNext(Integer value) {
//                                System.out.println("value : " + value);
//                                request(1);
//                            }
//                        }
                );
    }

    public void buffer() {
        // 以前是一次發一個，一個一個發
//        Flux<Integer> range = Flux.range(1, 10);
//// 緩衝區滿了以後，集滿給消費者消費⼀次最多可以拿到三個元素；湊滿數批量發給消費者
////                .subscribe(System.out::println);
//        range.subscribe(v -> System.out.println("類型 = " + v.getClass() + "v = " + v));
        // 現在
        // 10 元素，buffer(3)：消費者請求4次 數據消費完成
        Flux<List<Integer>> buffer = Flux.range(1, 10)// 原始流10個元素
                .buffer(3)// 緩衝區：緩存3個元素
                .log();
// 緩衝區滿了以後，集滿給消費者消費⼀次最多可以拿到三個元素；湊滿數批量發給消費者
//                .subscribe(System.out::println);

        // 現在
        // 消費者每次request(1) 拿到的是幾個真正的數據: buffer 的數據
        buffer.subscribe();// 先讓流生效就可以，自定義訂閱者感知 ， 或是用之前的傳三個方法 接收你的數據、接收你的異常、接收你的正常  > 找方法 customSubscribe()

        // 所有的操作符作用於發布者流，訂閱者只是拿到數據
        // 如果拿到的數據別人還要用，訂閱者就變成發布者了



//        buffer.subscribe(
////                v -> {
////            System.out.println("類型 = " + v.getClass() + "v = " + v);
////            v.forEach(i -> {
////                System.out.println("查詢訂單編號: " + i);
////            });
////
////        });
//                new BaseSubscriber<List<Integer>>() {
//                    @Override
//                    protected void hookOnSubscribe(Subscription subscription) {
//                        // 一旦產生訂閱 直接request
//                        System.out.println("綁定關係");
//                        request(12);// 代表請求次數，一次就一個數據 看數據是List還是integer
//                    }
//
//                    @Override
//                    protected void hookOnNext(List<Integer> value) {
//                        System.out.println("元素:" + value);
//                    }
//                }
//
//                );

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
                        i = 10 / (9 - i);// 數學運算異常  // 感知異常結束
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
