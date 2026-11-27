-- Se ejecuta al arrancar el SQL Client: define las tablas de la práctica

SET 'sql-client.execution.result-mode' = 'tableau';

-- Flujo sintético de clics: ~10 eventos/s
CREATE TABLE clicks (
  user_id INT,
  page_id INT,
  url     AS CONCAT('/page/', CAST(page_id AS STRING)),
  ts      AS LOCALTIMESTAMP,
  WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) WITH (
  'connector'          = 'datagen',
  'rows-per-second'    = '10',
  'fields.user_id.min' = '1',
  'fields.user_id.max' = '10',
  'fields.page_id.min' = '1',
  'fields.page_id.max' = '5'
);

-- Sink que escribe en la salida estándar de los TaskManagers
CREATE TABLE clicks_per_minute (
  window_start TIMESTAMP(3),
  window_end   TIMESTAMP(3),
  url          STRING,
  n            BIGINT
) WITH (
  'connector' = 'print'
);
