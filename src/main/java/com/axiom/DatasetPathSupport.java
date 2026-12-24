package com.axiom;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/** Resolves dataset paths while keeping input/output directory boundaries enforced. */
final class DatasetPathSupport {
    private DatasetPathSupport() {}

    static Path readableDatasetFile(String name, Path input, Path output) {
        if (name.startsWith("data/output/")) {
            String filename = name.substring("data/output/".length());
            if (filename.isBlank() || filename.contains("/") || filename.contains("\\")
                    || filename.equals(".") || filename.equals(".."))
                throw new IllegalArgumentException("출력 파일은 data/output 바로 아래의 파일만 읽을 수 있습니다.");
            try {
                Path outputRoot = output.toRealPath();
                Path p = output.resolve(filename).normalize();
                if (!p.startsWith(output) || !Files.isRegularFile(p))
                    throw new IllegalArgumentException("data/output 내부의 기존 파일만 읽을 수 있습니다.");
                Path real = p.toRealPath();
                if (!real.startsWith(outputRoot))
                    throw new IllegalArgumentException("심볼릭 링크를 통한 출력 파일 접근은 허용되지 않습니다.");
                return real;
            } catch (IOException e) {
                throw new IllegalArgumentException("출력 파일 경로를 확인할 수 없습니다.", e);
            }
        }
        return inputFile(name, input);
    }

    static Path inputFile(String name, Path input) {
        if (name.contains("/") || name.contains("\\") || name.equals(".") || name.equals(".."))
            throw new IllegalArgumentException("입력 파일명만 지정할 수 있습니다.");
        try {
            Path inputRoot = input.toRealPath();
            Path p = input.resolve(name).normalize();
            if (!p.startsWith(input) || !Files.isRegularFile(p))
                throw new IllegalArgumentException("data/input 내부의 기존 파일만 사용할 수 있습니다.");
            Path real = p.toRealPath();
            if (!real.startsWith(inputRoot))
                throw new IllegalArgumentException("심볼릭 링크를 통한 입력 파일 접근은 허용되지 않습니다.");
            return real;
        } catch (IOException e) {
            throw new IllegalArgumentException("입력 파일 경로를 확인할 수 없습니다.", e);
        }
    }

    static Path outputFile(String name, Path output) throws IOException {
        if (name.isBlank() || name.contains("/") || name.contains("\\") || name.equals(".") || name.equals(".."))
            throw new IllegalArgumentException("출력 파일명만 지정할 수 있습니다.");
        Files.createDirectories(output);
        if (Files.isSymbolicLink(output))
            throw new IllegalArgumentException("출력 폴더가 심볼릭 링크이면 사용할 수 없습니다.");
        Path p = output.resolve(name).normalize();
        if (!p.startsWith(output) || Files.isSymbolicLink(p))
            throw new IllegalArgumentException("잘못된 출력 경로 또는 심볼릭 링크입니다.");
        return p;
    }
}
