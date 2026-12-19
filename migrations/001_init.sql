-- Расширение включает хранение временных рядов в таблицах с разбиением по времени.
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- Исходные измерения разбиваются на части по времени записи.
CREATE TABLE IF NOT EXISTS metrics_raw (
    ts        TIMESTAMPTZ      NOT NULL,
    source_id TEXT             NOT NULL,
    metric    TEXT             NOT NULL,
    value     DOUBLE PRECISION NOT NULL
);
SELECT create_hypertable('metrics_raw', 'ts', if_not_exists => TRUE);
-- Индекс ускоряет поиск исходных измерений по источнику и времени.
CREATE INDEX IF NOT EXISTS metrics_raw_src_ts ON metrics_raw (source_id, ts DESC);

-- Составной ключ совпадает с ключом окна в движке агрегации.
CREATE TABLE IF NOT EXISTS metrics_agg (
    window_size TEXT             NOT NULL,
    bucket      TIMESTAMPTZ      NOT NULL,
    source_id   TEXT             NOT NULL,
    metric      TEXT             NOT NULL,
    cnt         BIGINT           NOT NULL,
    sum_v       DOUBLE PRECISION NOT NULL,
    min_v       DOUBLE PRECISION NOT NULL,
    max_v       DOUBLE PRECISION NOT NULL,
    avg_v       DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (window_size, bucket, source_id, metric)
);
SELECT create_hypertable('metrics_agg', 'bucket', if_not_exists => TRUE);
-- Индекс поддерживает выборки агрегатов по источнику, метрике, длительности и началу окна.
CREATE INDEX IF NOT EXISTS metrics_agg_lookup ON metrics_agg (source_id, metric, window_size, bucket DESC);

-- Журнал отказов отделён от измерений, а время регистрации задаёт база данных.
CREATE TABLE IF NOT EXISTS validation_errors (
    id        BIGSERIAL PRIMARY KEY,
    ts        TIMESTAMPTZ NOT NULL DEFAULT now(),
    source_id TEXT,
    reason    TEXT NOT NULL,
    payload   TEXT
);