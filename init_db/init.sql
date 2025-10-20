DROP TABLE IF EXISTS public.retail_transactions;

CREATE TABLE IF NOT EXISTS public.retail_transactions (
    id              SERIAL PRIMARY KEY,
    customer_id     INT NOT NULL,
    last_status     VARCHAR(50),
    pos_origin      VARCHAR(100),
    pos_destination VARCHAR(100),
    created_at      TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT (NOW() AT TIME ZONE 'utc'),
    updated_at      TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT (NOW() AT TIME ZONE 'utc'),
    deleted_at      TIMESTAMP WITHOUT TIME ZONE
);

INSERT INTO public.retail_transactions
    (customer_id, last_status, pos_origin, pos_destination)
VALUES
    (101, 'DELIVERED', 'Jakarta', 'Surabaya'),
    (102, 'IN TRANSIT', 'Bandung', 'Medan'),
    (103, 'PENDING', 'Yogyakarta', 'Bali');