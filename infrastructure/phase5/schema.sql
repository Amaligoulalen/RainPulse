BEGIN;
\getenv reader_password RP_READER
SELECT 'CREATE ROLE pulse_reader LOGIN' WHERE NOT EXISTS
(SELECT FROM pg_roles WHERE rolname='pulse_reader') \gexec
ALTER ROLE pulse_reader PASSWORD :'reader_password';
CREATE SCHEMA IF NOT EXISTS pulse;
CREATE TABLE IF NOT EXISTS pulse.daily (
  day date, region text NOT NULL, latitude float8, longitude float8,
  actual_mm float8 NOT NULL CHECK(actual_mm >= 0), severity text NOT NULL,
  dry_days integer, anomaly_mm float8, source text, model text, split text,
  predicted_mm float8 CHECK(predicted_mm >= 0),
  PRIMARY KEY (day, latitude, longitude)
);
CREATE TABLE IF NOT EXISTS pulse.scores (
  model text, split text, samples integer, rmse float8, mae float8, r2 float8,
  bias float8, wet_mae float8, heavy_mae float8, wet_hits integer, heavy_hits integer,
  PRIMARY KEY (model, split)
);
CREATE OR REPLACE VIEW pulse.periods AS
SELECT period, date_trunc(period,day)::date AS period_start, region, latitude, longitude,
       count(*) AS observed_days, sum(actual_mm) AS observed_mm,
       CASE WHEN count(*) = (date_trunc(period, day) + ('1 '||period)::interval)::date
                           - date_trunc(period,day)::date THEN sum(actual_mm) END AS complete_mm
FROM pulse.daily CROSS JOIN (VALUES ('month'),('year')) p(period)
GROUP BY period, date_trunc(period, day), region, latitude, longitude;
GRANT USAGE ON SCHEMA pulse TO pulse_reader;
GRANT SELECT ON pulse.daily, pulse.scores, pulse.periods TO pulse_reader;
TRUNCATE pulse.daily, pulse.scores;
