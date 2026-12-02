-- Unity Catalog objects for the medallion layers.
CREATE CATALOG IF NOT EXISTS fraud;
CREATE SCHEMA IF NOT EXISTS fraud.bronze COMMENT 'Raw, append-only landing data';
CREATE SCHEMA IF NOT EXISTS fraud.silver COMMENT 'Typed, validated, de-duplicated data';
CREATE SCHEMA IF NOT EXISTS fraud.gold   COMMENT 'Business-ready star schema for Power BI';
