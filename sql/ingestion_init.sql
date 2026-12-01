SELECT 'CREATE DATABASE ingestion_demo'
WHERE NOT EXISTS (
    SELECT 1 FROM pg_database WHERE datname = 'ingestion_demo'
)
\gexec

\connect ingestion_demo

CREATE TABLE IF NOT EXISTS documents (
    filename TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    chunks TEXT[] NOT NULL
);