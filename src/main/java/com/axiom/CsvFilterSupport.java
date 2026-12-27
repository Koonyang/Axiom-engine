package com.axiom;

import java.util.Locale;

/** Shared CSV condition comparison semantics used by filters and pipelines. */
final class CsvFilterSupport {
    private CsvFilterSupport() {}

    static boolean matches(String x, String op, String y) {
        String normalized = switch (op.trim().toLowerCase(Locale.ROOT)) {
            case "=", "==" -> "eq";
            case "!=", "<>" -> "ne";
            case ">" -> "gt";
            case ">=" -> "gte";
            case "<" -> "lt";
            case "<=" -> "lte";
            default -> op.trim().toLowerCase(Locale.ROOT);
        };
        try {
            double a = Double.parseDouble(x), b = Double.parseDouble(y);
            return switch (normalized) {
                case "eq" -> a == b;
                case "ne" -> a != b;
                case "gt" -> a > b;
                case "gte" -> a >= b;
                case "lt" -> a < b;
                case "lte" -> a <= b;
                default -> false;
            };
        } catch (NumberFormatException e) {
            return switch (normalized) {
                case "eq" -> x.equals(y);
                case "ne" -> !x.equals(y);
                case "contains" -> x.contains(y);
                default -> false;
            };
        }
    }
}
