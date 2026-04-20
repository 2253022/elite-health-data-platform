CREATE TABLE IF NOT EXISTS health_raw (
    id SERIAL PRIMARY KEY,
    country VARCHAR(10),
    year INT,
    indicator VARCHAR(50),
    value DOUBLE PRECISION,
    ingested_at TIMESTAMP DEFAULT NOW()
);

CREATE INDEX idx_country ON health_raw(country);
CREATE INDEX idx_year ON health_raw(year);
