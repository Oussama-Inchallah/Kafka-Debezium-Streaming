CREATE TABLE meteo (
    date DATE PRIMARY KEY,
    temperature FLOAT,
    pluie BOOLEAN,
    vent FLOAT,
    description TEXT
);

INSERT INTO
    meteo
VALUES (
        '2025-03-20',
        18.5,
        false,
        10,
        'ensoleillé'
    );