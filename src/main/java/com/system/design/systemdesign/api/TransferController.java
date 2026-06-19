package com.system.design.systemdesign.api;

import com.system.design.systemdesign.transfer.command.TransferCommand;
import com.system.design.systemdesign.transfer.command.TransferCommandHandler;
import com.system.design.systemdesign.transfer.query.TransferQueryHandler;
import com.system.design.systemdesign.transfer.query.TransferView;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/transfers")
public class TransferController {

    private final TransferCommandHandler commandHandler;
    private final TransferQueryHandler queryHandler;

    public TransferController(TransferCommandHandler commandHandler,
                               TransferQueryHandler queryHandler) {
        this.commandHandler = commandHandler;
        this.queryHandler = queryHandler;
    }

    /**
     * SYSTEM DESIGN entry point. This single endpoint triggers all 8 patterns in sequence.
     * POST body: { "fromAccount": "ACC001", "toAccount": "ACC002", "amount": 500.00 }
     */
    @PostMapping
    public ResponseEntity<Map<String, Object>> createTransfer(@RequestBody TransferRequest request) {
        TransferCommand command = new TransferCommand(request.fromAccount(), request.toAccount(), request.amount());
        TransferCommandHandler.TransferResult result = commandHandler.handle(command);
        return ResponseEntity.ok(Map.of(
                "transferId", result.transferId().toString(),
                "status", result.status()
        ));
    }

    /**
     * CQRS QUERY: Reads from the read model only. May be eventually consistent.
     */
    @GetMapping("/{id}")
    public ResponseEntity<TransferView> getTransfer(@PathVariable UUID id) {
        return queryHandler.findById(id)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    public record TransferRequest(String fromAccount, String toAccount, BigDecimal amount) {}
}
