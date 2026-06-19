package com.system.design.systemdesign.transfer.query;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface TransferViewRepository extends JpaRepository<TransferView, UUID> {}
