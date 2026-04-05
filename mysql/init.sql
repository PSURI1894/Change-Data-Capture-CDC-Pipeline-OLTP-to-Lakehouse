-- Inventory Management Operational Database (MySQL OLTP)
CREATE TABLE IF NOT EXISTS product_inventory (
    sku VARCHAR(50) PRIMARY KEY,
    product_name VARCHAR(150) NOT NULL,
    category VARCHAR(100) NOT NULL,
    stock_quantity INT NOT NULL,
    warehouse_id VARCHAR(20) NOT NULL,
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

-- Seed stock inventory
INSERT INTO product_inventory (sku, product_name, category, stock_quantity, warehouse_id) VALUES
('prod_phone12', 'iPhone 12 Pro Max', 'Electronics', 150, 'WH-EAST'),
('prod_laptop_pro', 'MacBook Pro 16 Inch', 'Electronics', 45, 'WH-EAST'),
('prod_tshirt_black', 'Classic Black T-Shirt', 'Apparel', 600, 'WH-WEST'),
('prod_coffee_maker', 'Espresso Automatica', 'Home Goods', 85, 'WH-CENTRAL');

-- comments # clean code
# assert tests
# inline docs
# style imports
# clean logging