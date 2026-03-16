package com.example.webfluxcalc.service;

import com.example.webfluxcalc.ComputationResult;
import com.example.webfluxcalc.FunctionExecutor;
import com.example.webfluxcalc.config.AppConfig;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

@Service
@Slf4j
@RequiredArgsConstructor
public class CalculateService {
    private final FunctionExecutor functionExecutor;
    private final AppConfig appConfig;

    /**
     * Основной метод, запускающий вычисления в зависимости от флага ordered.
     *
     * @param count   количество итераций
     * @param ordered true – упорядоченный вывод, false – неупорядоченный
     * @return поток строк в формате CSV для SSE
     */

    public Flux<String> calculate(int count, boolean ordered) {
        Flux<Integer> iterations = Flux.range(1, count)
                .delayElements(Duration.ofMillis(appConfig.getInterval()));
        if (ordered) {
            return orderedFlow(iterations);
        } else {
            return unorderedFlow(iterations);
        }
    }

    // ------------------- Неупорядоченный режим -------------------
    private Flux<String> unorderedFlow(Flux<Integer> iterations) {
        return iterations
                .flatMap(i -> Flux.merge(
                        computeFunction(i, 1, appConfig.getFunction1()),
                        computeFunction(i, 2, appConfig.getFunction2())
                ), 256)
                .map(ComputationResult::formatForUnordered)
                .doOnNext(line -> log.debug("Unordered output: {}", line));
    }

    private Mono<ComputationResult> computeFunction(int iter, int funcNumber, String funcCode) {
        return functionExecutor.compute(iter, funcNumber, funcCode);
    }


    // ------------------- Упорядоченный режим -------------------
    private Flux<String> orderedFlow(Flux<Integer> iterations) {
        Sinks.Many<String> sink = Sinks.many().unicast().onBackpressureBuffer();
        OrderedCollector collector = new OrderedCollector(sink);

        // Подписываемся на итерации и запускаем вычисления
        var disposable = iterations.subscribe(i -> {
            computeFunction(i, 1, appConfig.getFunction1())
                    .doOnNext(collector::addResult)
                    .subscribe();
            computeFunction(i, 2, appConfig.getFunction2())
                    .doOnNext(collector::addResult)
                    .subscribe();
        });

        // При отмене основного потока отменяем подписку на итерации
        return sink.asFlux()
                .doOnCancel(disposable::dispose)
                .doOnNext(line -> log.debug("Ordered output: {}", line));

    }

    /**
     * Внутренний класс для сбора и упорядоченной эмиссии результатов.
     */

    private static class OrderedCollector {
        private final Sinks.Many<String> sink;
        private final ConcurrentHashMap<Integer, ComputationResult> buffer1 = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<Integer, ComputationResult> buffer2 = new ConcurrentHashMap<>();
        private final AtomicInteger lastSent = new AtomicInteger(0);

        OrderedCollector(Sinks.Many<String> sink) {
            this.sink = sink;
        }

        public synchronized void addResult(ComputationResult result) {
            int iter = result.getIteration();
            if (result.getFuncNumber() == 1) {
                buffer1.put(iter, result);
            } else {
                buffer2.put(iter, result);
            }
            tryEmit();
        }

        private void tryEmit() {
            int next = lastSent.get() + 1;
            while (true) {
                ComputationResult r1 = buffer1.get(next);
                ComputationResult r2 = buffer2.get(next);
                if (r1 != null && r2 != null) {

                    // Формируем строку согласно ТЗ:
                    // <№ итерации>, <рез. функции 1>, <время 1>, <бф. функции 1>,
                    // <рез. функции 2>, <время 2>, <бф. функции 2>

                    // Размер буферов ДО удаления (текущее количество ожидающих результатов)
                    int buf1Size = buffer1.size();
                    int buf2Size = buffer2.size();

                    String line = String.format("%d,%s,%s,%d,%s,%s,%d",
                            next,
                            r1.formatForOrdered(), r1.getFormattedDuration(), buf1Size,
                            r2.formatForOrdered(), r2.getFormattedDuration(), buf2Size);
                    // Удаляем использованные результаты
                    buffer1.remove(next);
                    buffer2.remove(next);

                    // Отправляем в sink
                    var emitResult = sink.tryEmitNext(line);
                    if (emitResult.isFailure()) {
                        log.warn("Failed to emit ordered line for iteration {}: {}", next, emitResult);
                    }
                    lastSent.incrementAndGet();
                    next++;
                } else {
                    break;
                }
            }
        }


    }


}
