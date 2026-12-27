-- Find public water stops in a map viewport. Coordinates are WGS84 degrees.
CREATE TABLE categories (id INT PRIMARY KEY, label TEXT);
INSERT INTO categories VALUES (1, 'fountain'), (2, 'refill'), (3, 'shop');

CREATE TABLE places (
    id INT PRIMARY KEY, category_id INT, name TEXT, lat FLOAT, lon FLOAT
);
INSERT INTO places VALUES
    (15, 2, 'Water Park', 48.140, 11.575),
    (10, 1, 'Water Garden', 48.140, 11.575),
    (20, 2, 'Water Station', 48.138, 11.575),
    (30, 1, 'Water Tower', 48.151, 11.575),
    (40, 3, 'Water Store', 48.137, 11.575),
    (50, 2, 'Staff only', 48.137, 11.575),
    (60, 1, 'Water Gate', 48.137, 11.600);
CREATE INDEX places_viewport ON places (lat, lon);

-- BETWEEN includes the edges. Rank by unrounded distance, then by stable ID.
WITH stops AS (
    SELECT p.id AS id, p.name AS name, c.label AS category,
           GEO_DISTANCE(48.137, 11.575, p.lat, p.lon) AS distance_m
    FROM places p
    JOIN categories c ON c.id = p.category_id
    WHERE p.lat BETWEEN 48.130 AND 48.140
      AND p.lon BETWEEN 11.570 AND 11.580
      AND p.category_id IN (1, 2)
      AND p.name LIKE 'Water%'
)
SELECT id, name, category, ROUND(distance_m, 0) AS meters
FROM stops
ORDER BY distance_m, id
LIMIT 5;
