-- Daily air-quality summary per location/parameter, built entirely from the batch (OpenAQ)
-- side of the pipeline - no dependency on the (not yet implemented) Coinbase streaming data.
-- Grain: one row per country + location + parameter + day.
--
-- T-SQL (Azure SQL) doesn't allow GROUP BY on a SELECT-list alias the way BigQuery/Postgres do,
-- so reading_date is computed in an inner subquery first, then grouped on as a real column name.
with dated as (
    select
        country,
        location_id,
        location_name,
        parameter,
        value,
        cast(period__datetime_from__utc as date) as reading_date
    from {{ ref('stg_openaq') }}
)

select
    country,
    location_id,
    location_name,
    parameter,
    reading_date,
    count(*) as reading_count,
    avg(value) as avg_value,
    min(value) as min_value,
    max(value) as max_value
from dated
group by country, location_id, location_name, parameter, reading_date
