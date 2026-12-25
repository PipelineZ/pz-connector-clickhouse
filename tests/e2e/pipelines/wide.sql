INSERT INTO {{ sink('ch', 'wide_out') }}
select *
from {{ source('ch', 'wide_in') }}
