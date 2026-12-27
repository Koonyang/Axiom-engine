package com.axiom;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

final class ComputationSupport {
    private ComputationSupport() {}

    static ObjectNode calculate(String operation, double a, double b, ObjectMapper json) {
        double result = switch (operation) {
            case "add" -> a + b;
            case "subtract" -> a - b;
            case "multiply" -> a * b;
            case "divide" -> {
                if (b == 0) throw new IllegalArgumentException("0으로 나눌 수 없습니다.");
                yield a / b;
            }
            case "power" -> Math.pow(a, b);
            case "modulo" -> a % b;
            default -> throw new IllegalArgumentException("지원하지 않는 연산: " + operation);
        };
        if (!Double.isFinite(result)) throw new IllegalArgumentException("결과가 유한한 숫자가 아닙니다.");
        ObjectNode response = json.createObjectNode();
        response.put("success", true);
        response.put("result", result);
        return response;
    }

    static ObjectNode multiply(JsonNode matrixA, JsonNode matrixB, ObjectMapper json, Runnable cancellationCheck) {
        double[][] a = readMatrix(matrixA), b = readMatrix(matrixB);
        if (a.length == 0 || b.length == 0 || a[0].length != b.length)
            throw new IllegalArgumentException("행렬 크기가 맞지 않습니다.");
        int rows = a.length, columns = b[0].length, shared = b.length;
        for (double[] row : a) if (row.length != shared) throw new IllegalArgumentException("첫 번째 행렬이 불규칙합니다.");
        for (double[] row : b) if (row.length != columns) throw new IllegalArgumentException("두 번째 행렬이 불규칙합니다.");
        ArrayNode resultRows = json.createArrayNode();
        for (int i = 0; i < rows; i++) {
            cancellationCheck.run();
            ArrayNode row = resultRows.addArray();
            for (int j = 0; j < columns; j++) {
                double sum = 0;
                for (int q = 0; q < shared; q++) {
                    if ((q & 1023) == 0) cancellationCheck.run();
                    sum += a[i][q] * b[q][j];
                }
                if (!Double.isFinite(sum)) throw new IllegalArgumentException("행렬 계산 결과가 유효한 숫자 범위를 벗어났습니다.");
                row.add(sum);
            }
        }
        ObjectNode response = json.createObjectNode();
        response.put("success", true);
        response.set("result", resultRows);
        return response;
    }

    static double[][] readMatrix(JsonNode node) {
        if (!node.isArray() || node.isEmpty() || node.size() > 128)
            throw new IllegalArgumentException("행렬은 1~128개 행으로 제한됩니다.");
        double[][] matrix = new double[node.size()][];
        for (int i = 0; i < node.size(); i++) {
            JsonNode row = node.get(i);
            if (!row.isArray()) throw new IllegalArgumentException("행은 배열이어야 합니다.");
            if (row.isEmpty() || row.size() > 128 || (long) node.size() * row.size() > 16_384)
                throw new IllegalArgumentException("행렬은 최대 128x128 크기로 제한됩니다.");
            matrix[i] = new double[row.size()];
            for (int j = 0; j < row.size(); j++) {
                if (!row.get(j).isNumber() || !Double.isFinite(row.get(j).asDouble()))
                    throw new IllegalArgumentException("행렬 원소는 유한한 숫자여야 합니다.");
                matrix[i][j] = row.get(j).asDouble();
            }
        }
        return matrix;
    }
}
