package com.axiom;

import java.util.HashMap;
import java.util.Map;

/** Shared aggregation state and numeric accumulation used by group and pipeline tools. */
final class GroupAggregationSupport {
    private GroupAggregationSupport() {}

    static final class GroupAggregation {
        final String operation;
        final String numericColumn;
        final String outputName;
        int valueIndex = -1;

        GroupAggregation(String operation, String numericColumn, String outputName) {
            this.operation = operation;
            this.numericColumn = numericColumn;
            this.outputName = outputName;
        }
    }

    static final class NumericAccumulator {
        long count;
        double sum;
        double min = Double.POSITIVE_INFINITY;
        double max = Double.NEGATIVE_INFINITY;
        java.math.BigDecimal decimalSum;
        long integralDecimalSum;

        NumericAccumulator(boolean trackDecimalPrecision) {
            // Keep integral inputs in a primitive accumulator. Most CSV metrics
            // are whole numbers, so decimal rounding needs only one BigDecimal
            // conversion per group rather than one allocation per input row.
            decimalSum = null;
        }

        void add(double value, boolean trackDecimalPrecision) {
            sum += value;
            min = Math.min(min, value);
            max = Math.max(max, value);
            if (trackDecimalPrecision) {
                if (decimalSum != null) {
                    decimalSum = decimalSum.add(java.math.BigDecimal.valueOf(value));
                } else if (value == Math.rint(value) && value >= -0x1.0p63 && value < 0x1.0p63) {
                    try {
                        integralDecimalSum = Math.addExact(integralDecimalSum, (long) value);
                    } catch (ArithmeticException overflow) {
                        decimalSum = java.math.BigDecimal.valueOf(integralDecimalSum)
                            .add(java.math.BigDecimal.valueOf(value));
                    }
                } else {
                    decimalSum = java.math.BigDecimal.valueOf(integralDecimalSum)
                        .add(java.math.BigDecimal.valueOf(value));
                }
            }
            count++;
        }

        java.math.BigDecimal preciseSum() {
            return decimalSum != null ? decimalSum : java.math.BigDecimal.valueOf(integralDecimalSum);
        }
    }

    static double roundedAggregate(NumericAccumulator metric, String operation, int decimalPlaces) {
        java.math.BigDecimal value = switch (operation) {
            case "sum" -> metric.preciseSum();
            case "mean" -> metric.preciseSum().divide(java.math.BigDecimal.valueOf(metric.count),
                decimalPlaces, java.math.RoundingMode.HALF_UP);
            case "min" -> java.math.BigDecimal.valueOf(metric.min);
            case "max" -> java.math.BigDecimal.valueOf(metric.max);
            default -> throw new IllegalArgumentException("Unsupported rounded aggregation: " + operation);
        };
        return value.setScale(decimalPlaces, java.math.RoundingMode.HALF_UP).doubleValue();
    }

    static final class GroupAccumulator {
        long rows;
        final Map<String, NumericAccumulator> metrics = new HashMap<>();
    }

}
