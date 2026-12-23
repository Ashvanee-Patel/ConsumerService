package com.ashvanee.ConsumerService.dto;

import lombok.*;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class CustomerEvent {
    private Long customerId;
    private String customerName;
    private String action;
}