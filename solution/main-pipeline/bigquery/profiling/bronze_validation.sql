SELECT
  CONCAT(
    'SELECT * FROM `',
    table_catalog, '.', table_schema, '.', table_name,
    '` LIMIT 5;'
  ) AS query
FROM `vd-learns-hackathon.bronze_vd_learns.INFORMATION_SCHEMA.TABLES`
WHERE table_type = 'BASE TABLE'
ORDER BY table_name;
