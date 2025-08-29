DROP TABLE IF EXISTS company;

CREATE TABLE IF NOT EXISTS company (
    symbol TEXT,
    security TEXT,
    gics_sector TEXT,
    gics_sub_industry TEXT,
    headquarters_location TEXT,
    date_added DATE,
    cik TEXT,
    year_founded TEXT
);