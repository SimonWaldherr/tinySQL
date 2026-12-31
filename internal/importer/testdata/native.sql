-- Minimal GeoPackage feature subset for reader tests. The WKT strings
-- are abbreviated markers to make the extension precedence observable.
-- Regenerate in an empty directory with sqlite3 native.gpkg < native.sql.
PRAGMA page_size = 512;
PRAGMA application_id = 1196444487;
PRAGMA user_version = 10400;

CREATE TABLE gpkg_spatial_ref_sys (
    srs_name TEXT NOT NULL, srs_id INTEGER NOT NULL PRIMARY KEY,
    organization TEXT NOT NULL, organization_coordsys_id INTEGER NOT NULL,
    definition TEXT NOT NULL, description TEXT, definition_12_063 TEXT);
INSERT INTO gpkg_spatial_ref_sys VALUES
    ('Undefined Cartesian', -1, 'NONE', -1, 'undefined', NULL, NULL),
    ('Undefined geographic', 0, 'NONE', 0, 'undefined', NULL, NULL),
    ('WGS 84', 4326, 'EPSG', 4326, 'legacy', NULL, 'WKT2'),
    ('UTM 32N', 25832, 'EPSG', 25832, 'projected', NULL, NULL);

CREATE TABLE gpkg_contents (
    table_name TEXT NOT NULL PRIMARY KEY, data_type TEXT NOT NULL,
    identifier TEXT UNIQUE, description TEXT DEFAULT '',
    last_change DATETIME NOT NULL DEFAULT '2025-01-02T03:04:05.000Z',
    min_x DOUBLE, min_y DOUBLE, max_x DOUBLE, max_y DOUBLE, srs_id INTEGER);
INSERT INTO gpkg_contents (table_name, data_type, identifier, min_x, min_y, max_x, max_y, srs_id) VALUES
    ('towns "2026"', 'features', 'Towns', -123, 15, 11.5, 48.25, 4326),
    ('projected', 'features', 'Eastings', NULL, NULL, NULL, NULL, 25832);

-- Deliberately reorder the catalog columns and their primary key positions.
CREATE TABLE gpkg_geometry_columns (
    srs_id INTEGER NOT NULL, column_name TEXT NOT NULL, table_name TEXT NOT NULL,
    geometry_type_name TEXT NOT NULL, z TINYINT NOT NULL, m TINYINT NOT NULL,
    PRIMARY KEY (table_name, column_name)) WITHOUT ROWID;
INSERT INTO gpkg_geometry_columns VALUES
    (4326, 'geom', 'towns "2026"', 'POINT', 0, 0),
    (25832, 'geom', 'projected', 'POINT', 0, 0);

CREATE TABLE "towns ""2026""" (
    fid INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL, name TEXT, active BOOLEAN,
    geom POINT, data BLOB, height DOUBLE);
INSERT INTO "towns ""2026""" VALUES
    (42,'München',1,X'47500001e6100000010100000000000000000027400000000000204840',zeroblob(2048),42),
    (97,'West',0,X'47500001e610000001010000000000000000c05ec00000000000002e40',X'12ab',12.25),
    (109,NULL,NULL,NULL,NULL,NULL);

CREATE TABLE projected (fid INTEGER PRIMARY KEY, geom POINT);
INSERT INTO projected VALUES
    (99,X'47500001e8640000010100000000000000006091400000000000908b40');
