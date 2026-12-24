package com.example.timedeal.domain.order.entity;

public enum OrderStatus {
    PENDING, COMPLETED, FAILED;

    public boolean isFinal() {
        return switch (this) {
            case PENDING -> false;
            case COMPLETED, FAILED -> true;
        };
    }
}
