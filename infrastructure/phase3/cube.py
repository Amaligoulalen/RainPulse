"""Materialise the pilot's analytical tables with Spark SQL."""
import sys
from bronze import session

spark = session()
test = "--self-test" in sys.argv
root = "/tmp/test-gold/" if test else "/lake/gold/"


def publish(name, query):
    frame = spark.sql(query)
    frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(root + name)
    spark.read.format("delta").load(root + name).createOrReplaceTempView(name)


try:
    if test:
        spark.sql("""SELECT 'fixture' region, 33.5 latitude, -7.5 longitude,
            'test' product, 'test' version, 'mm/hr' unit,
            timestamp_seconds(1704067200 + id*1800) observed_at,
            date(timestamp_seconds(1704067200 + id*1800)) event_date,
            0.5D interval_mm FROM range(95)""").write.format("delta").save(root + "fact_precipitation")
    spark.read.format("delta").load(root + "fact_precipitation").createOrReplaceTempView("facts")
    publish("dim_date", """
        SELECT DISTINCT event_date, year(event_date) AS yr, month(event_date) AS mo,
          CASE WHEN month(event_date) IN (12,1,2) THEN 'DJF'
               WHEN month(event_date) BETWEEN 3 AND 5 THEN 'MAM'
               WHEN month(event_date) BETWEEN 6 AND 8 THEN 'JJA' ELSE 'SON' END AS season
        FROM facts""")
    publish("dim_time", "SELECT DISTINCT date_format(observed_at, 'HH:mm') AS utc_time FROM facts")
    publish("dim_region", "SELECT DISTINCT region FROM facts")
    publish("dim_location", "SELECT DISTINCT latitude, longitude, region FROM facts")
    publish("dim_data_source", "SELECT DISTINCT product, version, unit FROM facts")
    for period, expected in [("hourly", 2), ("daily", 48), ("monthly", "48 * day(last_day(period_start))")]:
        unit = {"hourly": "hour", "daily": "day", "monthly": "month"}[period]
        publish("precipitation_" + period, f"""
          WITH totals AS (
            SELECT region, latitude, longitude, date_trunc('{unit}', observed_at) AS period_start,
                   count(*) AS n, count(DISTINCT observed_at) AS slots, sum(interval_mm) AS partial_mm
            FROM facts GROUP BY region, latitude, longitude, date_trunc('{unit}', observed_at))
          SELECT *, {expected} AS expected_slots,
            CASE WHEN n = slots AND slots = {expected} THEN partial_mm END AS total_mm
          FROM totals""")
    publish("regional_precipitation_statistics", """
        WITH daily AS (
          SELECT region, date(period_start) AS event_date, count(total_mm) AS valid_cells,
            sum(total_mm*cos(radians(latitude)))/sum(IF(total_mm IS NULL,NULL,cos(radians(latitude)))) AS mean_mm
          FROM precipitation_daily GROUP BY region, date(period_start))
        SELECT *, mean_mm - lag(mean_mm) OVER (PARTITION BY region ORDER BY event_date) AS change_mm
        FROM daily""")
    publish("rainfall_cube", """
        SELECT region, yr, mo, season, severity, grouping_id() AS grouping_mask,
               count(*) AS cell_days, avg(total_mm) AS mean_cell_day_mm
        FROM (SELECT region, yr, mo, season, total_mm,
              CASE WHEN total_mm >= 20 THEN 'heavy' WHEN total_mm >= 1 THEN 'wet'
                   ELSE 'below_1mm' END AS severity
              FROM precipitation_daily JOIN dim_date ON date(period_start)=event_date
              WHERE total_mm IS NOT NULL)
        GROUP BY CUBE(region, yr, mo, season, severity)""")
    publish("seasonal_rollup", """
        SELECT region, yr, season, avg(mean_mm) AS mean_daily_mm, count(mean_mm) AS days
        FROM regional_precipitation_statistics JOIN dim_date USING(event_date)
        GROUP BY ROLLUP(region, yr, season)""")
    publish("extreme_rainfall_events", "SELECT * FROM precipitation_daily WHERE total_mm >= 20")
    spark.sql("SELECT * FROM regional_precipitation_statistics ORDER BY event_date").show()
    if test:
        assert [r.total_mm for r in spark.table("precipitation_daily").orderBy("period_start").collect()] == [24, None]
        assert spark.table("precipitation_monthly").first().total_mm is None
        assert spark.table("extreme_rainfall_events").count() == 1
        print("Synthetic cube tests passed")
finally:
    spark.stop()
