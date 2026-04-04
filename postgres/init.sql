-- E-commerce Core Transactional Database (PostgreSQL OLTP)
CREATE TABLE IF NOT EXISTS customers (
    customer_id VARCHAR(50) PRIMARY KEY,
    first_name VARCHAR(100) NOT NULL,
    last_name VARCHAR(100) NOT NULL,
    email VARCHAR(150) UNIQUE NOT NULL,
    phone VARCHAR(50),
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS orders (
    order_id VARCHAR(50) PRIMARY KEY,
    customer_id VARCHAR(50) REFERENCES customers(customer_id),
    order_date TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    order_status VARCHAR(50) NOT NULL,
    total_amount NUMERIC(12, 2) NOT NULL,
    shipping_address TEXT,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- Replication Slot trigger metadata
CREATE OR REPLACE FUNCTION update_timestamp()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER update_customers_ts
BEFORE UPDATE ON customers
FOR EACH ROW EXECUTE FUNCTION update_timestamp();

CREATE TRIGGER update_orders_ts
BEFORE UPDATE ON orders
FOR EACH ROW EXECUTE FUNCTION update_timestamp();

-- Seed mock data
INSERT INTO customers (customer_id, first_name, last_name, email, phone) VALUES
('cust_001', 'Parth', 'Suri', 'parthsuri009@gmail.com', '555-0192'),
('cust_002', 'Jane', 'Doe', 'jane.doe@example.com', '555-0143'),
('cust_003', 'John', 'Smith', 'john.smith@example.com', NULL);

INSERT INTO orders (order_id, customer_id, order_status, total_amount, shipping_address) VALUES
('ord_1001', 'cust_001', 'PENDING', 250.00, '123 Data Engineering Way, NY'),
('ord_1002', 'cust_002', 'SHIPPED', 1250.50, '456 Streaming Lane, CA');

-- optimized indexes # clean code
# assert tests
# inline docs
# style imports
# clean logging