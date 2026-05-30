CREATE TABLE users (
    id SERIAL PRIMARY KEY,
    name VARCHAR(100),
    email VARCHAR(100) UNIQUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create a publication that includes all tables for our CDC to listen to
CREATE PUBLICATION gocdc_pub FOR ALL TABLES;
