package com.example.kafka.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Student {
    private String studentId;
    private String studentName;
    private List<Enrollment> enrollments;
    private Instant processedAt;

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Enrollment {
        private String courseId;
        private String courseName;
        private String status;
        private LocalDate enrollmentDate;
    }
}
