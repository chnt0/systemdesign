CREATE SCHEMA IF NOT EXISTS write_schema;
CREATE SCHEMA IF NOT EXISTS read_schema;

CREATE TABLE IF NOT EXISTS write_schema.transfers (
    id           UUID         PRIMARY KEY,
    from_account VARCHAR(20)  NOT NULL,
    to_account   VARCHAR(20)  NOT NULL,
    amount       DECIMAL(15,2) NOT NULL,
    status       VARCHAR(30)  NOT NULL,
    created_at   TIMESTAMP    NOT NULL
);

CREATE TABLE IF NOT EXISTS read_schema.transfer_views (
    id           UUID         PRIMARY KEY,
    from_account VARCHAR(20),
    to_account   VARCHAR(20),
    amount       DECIMAL(15,2),
    status       VARCHAR(30),
    fraud_result VARCHAR(30),
    updated_at   TIMESTAMP
);
