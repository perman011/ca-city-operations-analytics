-- Warns when more than 100 Los Angeles requests have a department that la_departments.csv doesn't
-- list, which leaves their department empty. It returns request numbers and no spellings, so a
-- person's name can't end up in stored test results. The loader saves such a spelling as
-- Unlisted: ask the city's API what it was.
{{ config(severity='warn', warn_if='>100') }}

with versions as (

    select casenumber, department_name, systemmodstamp, _dlt_load_id
    from {{ source('bronze', 'los_angeles') }}

    union all by name

    select
        srnumber as casenumber, owner as department_name, updateddate as systemmodstamp,
        _dlt_load_id
    from {{ source('bronze', 'los_angeles_old') }}

),

newest as (

    select casenumber, {{ la_department_spelling('department_name') }} as spelling
    from versions
    qualify row_number() over (
        partition by casenumber
        order by systemmodstamp desc, _dlt_load_id desc
    ) = 1

)

select n.casenumber
from newest as n
left join {{ ref('la_departments') }} as d on d.spelling = n.spelling
where n.spelling <> '' and d.department is null
