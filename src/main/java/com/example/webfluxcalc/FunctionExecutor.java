package com.example.webfluxcalc;

import reactor.core.publisher.Mono;


public interface FunctionExecutor {
    Mono<ComputationResult> compute (int iter, int funcNumber, String funcCode);
}
