-- Authored for reference. Not executed by this repository.
{{ config(materialized='table') }}

select
    p.person_id, p.age_years, p.gender, p.race, p.state, p.is_deceased,
    coalesce(v.n_visits, 0)     as n_visits,
    coalesce(v.total_cost, 0)   as total_cost,
    coalesce(c.n_conditions, 0) as n_conditions
from {{ ref('person') }} p
left join (
    select person_id, count(*) as n_visits, sum(base_cost) as total_cost
    from {{ ref('visit_occurrence') }} group by person_id
) v on v.person_id = p.person_id
left join (
    select person_id, count(distinct condition_code) as n_conditions
    from {{ ref('condition_occurrence') }} group by person_id
) c on c.person_id = p.person_id
