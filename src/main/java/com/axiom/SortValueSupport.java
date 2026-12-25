package com.axiom;

final class SortValueSupport {
    private SortValueSupport() {}

    static double parseFiniteNumber(String raw) {
        String value = raw == null ? "" : raw.trim();
        try {
            double parsed = Double.parseDouble(value);
            if (!Double.isFinite(parsed)) throw new NumberFormatException();
            return parsed;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("숫자 정렬 열에 숫자가 아닌 값이 있습니다: " + value);
        }
    }

    static int compare(String left, String right, String sortType, String order) {
        int compared = "numeric".equals(sortType)
            ? Double.compare(parseFiniteNumber(left), parseFiniteNumber(right))
            : String.CASE_INSENSITIVE_ORDER.compare(left, right);
        return "desc".equals(order) ? -compared : compared;
    }
}
