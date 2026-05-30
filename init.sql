CREATE TABLE IF NOT EXISTS summaries (
    id SERIAL PRIMARY KEY,
    transcript TEXT,
    summary TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
)