-- Authored for reference. Not executed by this repository.
-- The incremental block is the dbt equivalent of the watermark handling in
-- src/pipeline/models.py::stg_observations.
{{ config(materialized='incremental', unique_key=['encounter_id', 'code']) }}

select
    patient_id,
    encounter_id,
    try_cast(date as date)    as observed_on,
    trim(code)                as measurement_code,
    trim(description)         as measurement_name,
    try_cast(value as double) as value_as_number,
    trim(units)               as unit
from {{ source('landing', 'observations') }}

{% if is_incremental() %}
where try_cast(date as date) > (select coalesce(max(observed_on), '1900-01-01') from {{ this }})
{% endif %}
