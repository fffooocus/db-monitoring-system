-- Схема навчальної БД інтернет-магазину.
-- Дані в ній постійно змінює сервіс generator, а consumer пише журнал подій.

CREATE TABLE customers (
    id          SERIAL PRIMARY KEY,
    full_name   TEXT        NOT NULL,
    email       TEXT        NOT NULL UNIQUE,
    city        TEXT        NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE products (
    id        SERIAL PRIMARY KEY,
    name      TEXT           NOT NULL,
    category  TEXT           NOT NULL,
    price     NUMERIC(10, 2) NOT NULL CHECK (price > 0),
    stock     INTEGER        NOT NULL CHECK (stock >= 0)
);

CREATE TABLE orders (
    id           SERIAL PRIMARY KEY,
    customer_id  INTEGER        NOT NULL REFERENCES customers (id) ON DELETE CASCADE,
    status       TEXT           NOT NULL DEFAULT 'new'
                 CHECK (status IN ('new', 'paid', 'shipped', 'delivered', 'cancelled')),
    total        NUMERIC(12, 2) NOT NULL DEFAULT 0,
    created_at   TIMESTAMPTZ    NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ    NOT NULL DEFAULT now()
);

CREATE TABLE order_items (
    id          SERIAL PRIMARY KEY,
    order_id    INTEGER        NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
    product_id  INTEGER        NOT NULL REFERENCES products (id),
    quantity    INTEGER        NOT NULL CHECK (quantity > 0),
    price       NUMERIC(10, 2) NOT NULL
);

-- Журнал подій, отриманих через RabbitMQ (заповнює consumer).
CREATE TABLE event_log (
    id            BIGSERIAL PRIMARY KEY,
    event_type    TEXT        NOT NULL,
    order_id      INTEGER,
    payload       JSONB       NOT NULL,
    published_at  TIMESTAMPTZ NOT NULL,
    processed_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_orders_status      ON orders (status);
CREATE INDEX idx_orders_customer    ON orders (customer_id);
CREATE INDEX idx_orders_created_at  ON orders (created_at);
CREATE INDEX idx_order_items_order  ON order_items (order_id);
CREATE INDEX idx_event_log_type     ON event_log (event_type, processed_at);

-- Початкові дані
INSERT INTO products (name, category, price, stock)
SELECT p.name, p.category, p.price, 50 + (random() * 150)::int
FROM (VALUES
    ('Ноутбук Lenovo IdeaPad', 'Ноутбуки', 24999.00),
    ('Ноутбук ASUS VivoBook', 'Ноутбуки', 21499.00),
    ('Ноутбук Apple MacBook Air', 'Ноутбуки', 47999.00),
    ('Смартфон Samsung Galaxy A55', 'Смартфони', 15999.00),
    ('Смартфон Xiaomi Redmi Note', 'Смартфони', 8999.00),
    ('Смартфон Apple iPhone 15', 'Смартфони', 36999.00),
    ('Навушники Sony WH-1000XM5', 'Аудіо', 12999.00),
    ('Навушники JBL Tune 520', 'Аудіо', 1899.00),
    ('Колонка JBL Flip 6', 'Аудіо', 4599.00),
    ('Монітор Dell 27"', 'Монітори', 10999.00),
    ('Монітор LG UltraGear 24"', 'Монітори', 6799.00),
    ('Клавіатура Logitech MX Keys', 'Периферія', 4299.00),
    ('Миша Logitech G102', 'Периферія', 899.00),
    ('Вебкамера Logitech C920', 'Периферія', 2799.00),
    ('SSD Samsung 990 Pro 1TB', 'Комплектуючі', 4499.00),
    ('Відеокарта RTX 4060', 'Комплектуючі', 13999.00),
    ('Оперативна пам''ять 32GB DDR5', 'Комплектуючі', 4199.00),
    ('Роутер TP-Link Archer AX55', 'Мережа', 3299.00),
    ('Павербанк Xiaomi 20000mAh', 'Аксесуари', 1199.00),
    ('Чохол для ноутбука 15.6"', 'Аксесуари', 599.00)
) AS p(name, category, price);

INSERT INTO customers (full_name, email, city)
SELECT 'Клієнт ' || g,
       'customer' || g || '@example.com',
       (ARRAY['Київ', 'Львів', 'Харків', 'Одеса', 'Дніпро', 'Вінниця', 'Полтава'])[1 + (g % 7)]
FROM generate_series(1, 50) AS g;
