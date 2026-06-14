-- Source table that Debezium will capture changes from.
CREATE TABLE IF NOT EXISTS customers (
    id          INTEGER PRIMARY KEY,
    first_name  VARCHAR(100) NOT NULL,
    last_name   VARCHAR(100) NOT NULL,
    email       VARCHAR(255) NOT NULL,
    updated_at  TIMESTAMP    NOT NULL DEFAULT now()
);

-- REPLICA IDENTITY FULL makes UPDATE/DELETE events carry the full old row,
-- which the JDBC sink needs to correctly apply deletes by primary key.
ALTER TABLE customers REPLICA IDENTITY FULL;

INSERT INTO customers (id, first_name, last_name, email) VALUES
    (1001, 'Ada',   'Lovelace', 'ada@example.com'),
    (1002, 'Alan',  'Turing',   'alan@example.com'),
    (1003, 'Grace', 'Hopper',   'grace@example.com')
ON CONFLICT (id) DO NOTHING;
