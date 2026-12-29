-- Authored for reference. Not executed by this repository.
{{ config(materialized='view') }}

select distinct
    patient_id,
    try_cast(birthdate as date)                   as birth_date,
    nullif(upper(trim(gender)), '')               as gender,
    lower(trim(race))                             as race,
    upper(trim(state))                            as state,
    nullif(upper(trim(marital_status)), '')       as marital_status,
    try_cast(nullif(trim(deathdate), '') as date) as death_date
from {{ source('landing', 'patients') }}
