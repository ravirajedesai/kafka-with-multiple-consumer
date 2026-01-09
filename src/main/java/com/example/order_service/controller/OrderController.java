package com.example.order_service.controller;

import com.example.base_domains.dto.Order;
import com.example.base_domains.dto.OrderEvent;
import com.example.order_service.kafka.OrderProducer;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/kafka")
public class OrderController {

    private final OrderProducer orderproducer;

    public OrderController(OrderProducer orderproducer) {
        this.orderproducer = orderproducer;
    }
    @PostMapping("/orders")
    public ResponseEntity<String> placeOrder(@RequestBody Order order){

        OrderEvent orderEvent=new OrderEvent();
        orderEvent.setStatus("PENDING");
        orderEvent.setMessage("Order Status is Pending..");
        orderEvent.setOrder(order);

        orderproducer.sendMessage(orderEvent);

        return ResponseEntity.ok("Order Placed Successfully...");

    }
}
