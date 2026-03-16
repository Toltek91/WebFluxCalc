package com.example.webfluxcalc;

import lombok.Value;

@Value
public class ComputationResult {
    int iteration;
    int funcNumber;//1 ил 2
    Object value; // число (Double) или строка ошибки
    long durationMs;  // время выполнения в миллисекундах
    boolean isError;

    public String getResultString() {
        if (isError) {
            return "error: " + value;
        }
        // Форматируем число без лишних нулов
        if (value instanceof Double) {
            Double doubleValue = (Double) value;
            if (doubleValue == doubleValue.longValue()) {
                return String.valueOf(doubleValue.longValue());
            }
            return String.valueOf(doubleValue);
        }
        return value.toString();
    }

    /**
     * Форматирование длительности с суффиксом "ms"
     */
    public String getFormattedDuration() {
        return durationMs + "ms";
    }

    public String formatForUnordered() {
        if (isError) {
            return String.format("%d, %d, error: %s,%s", iteration, funcNumber, value, getFormattedDuration());
        }
        return String.format("%d,%d,%s,%s", iteration, funcNumber, getResultString(), getFormattedDuration());
    }

    /**
     * Форматирование для упорядоченного режима - часть строки для одной функции
     * Используется внутри OrderedCollector
     */
    public String formatForOrdered() {
        if (isError) {
            return "error: " + value;
        }
        return getResultString();
    }

}
