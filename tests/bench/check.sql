-- Correctness checks after a benchmark run. Every problem count should be 0.
\pset footer off
\echo '== status counts'
select status, count(*) from blnk.transactions group by status order by status;

\echo '== double-entry: sum of all balances (expect 0)'
select coalesce(sum(balance),0) as sum_balance,
       coalesce(sum(credit_balance),0) - coalesce(sum(debit_balance),0) as sum_credit_minus_debit
from blnk.balances;

\echo '== balances whose stored credit/debit/balance != sum of APPLIED transactions (expect 0)'
with mv as (
  select destination as b, precise_amount as cr, 0::numeric as dr from blnk.transactions where status = 'APPLIED'
  union all
  select source as b, 0::numeric, precise_amount from blnk.transactions where status = 'APPLIED'
), agg as (
  select b, sum(cr) as cr, sum(dr) as dr from mv group by b
)
select count(*) as mismatched_balances
from blnk.balances x
left join agg on agg.b = x.balance_id
where x.credit_balance <> coalesce(agg.cr,0)
   or x.debit_balance  <> coalesce(agg.dr,0)
   or x.balance        <> x.credit_balance - x.debit_balance;

\echo '== duplicate references (expect 0)'
select count(*) as duplicate_references from (
  select reference from blnk.transactions group by reference having count(*) > 1) d;

\echo '== QUEUED transactions with no APPLIED/REJECTED outcome (expect 0 once drained)'
select count(*) as queued_unresolved
from blnk.transactions q
where q.status = 'QUEUED'
  and not exists (select 1 from blnk.transactions c
                  where c.parent_transaction = q.transaction_id and c.status in ('APPLIED','REJECTED'));

\echo '== QUEUED transactions with more than one APPLIED outcome (expect 0)'
select count(*) as queued_applied_twice from (
  select q.transaction_id from blnk.transactions q
  join blnk.transactions c on c.parent_transaction = q.transaction_id and c.status = 'APPLIED'
  where q.status = 'QUEUED'
  group by q.transaction_id having count(*) > 1) d;

\echo '== REJECTED rows'
select count(*) as rejected from blnk.transactions where status = 'REJECTED';
