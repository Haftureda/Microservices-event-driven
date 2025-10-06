package com.haftu.stock_service.controller;

import com.haftu.stock_service.model.Stock;
import com.haftu.stock_service.service.StockService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/stocks")
public class StockController {

    @Autowired
    private StockService stockService;

    @PostMapping
    public ResponseEntity<Stock> addStock(@RequestBody Stock stock) {
        Stock savedStock = stockService.addStock(stock);
        return ResponseEntity.ok(savedStock);
    }

    @GetMapping("/{barcode}")
    public ResponseEntity<Stock> getStock(@PathVariable String barcode) {
        Stock stock = stockService.getStock(barcode);
        return ResponseEntity.ok(stock);
    }
    @GetMapping("/health")
    public ResponseEntity<String> health() {
        return ResponseEntity.ok("Stock Service is healthy");
    }
}