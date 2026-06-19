package com.system.design.systemdesign.transfer.query;

import org.springframework.stereotype.Service;

import java.util.Optional;
import java.util.UUID;

/**
 * CQRS QUERY HANDLER: Reads transfer state from the read model only.
 * Never touches the write DB. Never modifies state.
 * The read model is eventually consistent — it may lag behind the write model
 * by the time Kafka events propagate and the read DB is updated.
 *
 * Interview talking point: "If you call GET immediately after POST, you might see
 * status=INITIATED even though fraud check already completed. This is eventual consistency."
 */
@Service
public class TransferQueryHandler {

    private final TransferViewRepository viewRepository;

    public TransferQueryHandler(TransferViewRepository viewRepository) {
        this.viewRepository = viewRepository;
    }

    public Optional<TransferView> findById(UUID id) {
        return viewRepository.findById(id);
    }
}
