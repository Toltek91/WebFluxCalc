package com.example.webfluxcalc;

import lombok.extern.slf4j.Slf4j;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.PolyglotException;
import org.graalvm.polyglot.Value;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

@Component
@Slf4j
public class JavaSriptExecutor implements FunctionExecutor {
    @Override
    public Mono<ComputationResult> compute(int iter, int funcNumber, String funcCode) {
        return Mono.fromCallable(() -> {
            long start = System.nanoTime();
            try (Context context = Context.create("js")) {
                context.eval("js", "var f = " + funcCode);
                Value f = context.getBindings("js").getMember("f");
                if (f == null || !f.canExecute()) {
                    throw new IllegalArgumentException("Invalid function code");
                }

                Value result = f.execute(iter);
                long duration = (System.nanoTime() - start) / 1_000_000;
                if (result.isNumber()) {
                    double number = result.asDouble();
                    return new ComputationResult(iter, funcNumber, number, duration, false);
                } else {
                    return new ComputationResult(iter, funcNumber, "Non-numeric result", duration, true);
                }
            } catch (PolyglotException e) {
                long durationMs = (System.nanoTime() - start) / 1_000_000;
                return new ComputationResult(iter, funcNumber, e.getMessage(), durationMs, true);
            } catch (Exception e) {
                long durationMs = (System.nanoTime() - start) / 1_000_000;
                return new ComputationResult(iter, funcNumber, e.getMessage(), durationMs, true);
            }
        }).subscribeOn(Schedulers.boundedElastic());
    }
}

