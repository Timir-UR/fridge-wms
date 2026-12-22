CREATE TABLE transfers (
    transfer_id UUID PRIMARY KEY,
    product_id BIGINT NOT NULL,
    target_storage_id INTEGER NOT NULL CHECK (target_storage_id IN (0, 1)),
    name TEXT NOT NULL,
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    expires_at DATE,
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'completed'))
);