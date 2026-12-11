"""TPC-H query templates (spec text, flattened joins) with substitution parameters drawn from the
ranges in the TPC-H specification, clause 2.4. Q1, Q6, Q12 touch only lake tables; Q3, Q5, Q10,
Q14, Q19 join lake fact tables with operational dimension tables."""
import random

SEGMENTS = ["AUTOMOBILE", "BUILDING", "FURNITURE", "MACHINERY", "HOUSEHOLD"]
REGIONS = ["AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST"]
SHIPMODES = ["REG AIR", "AIR", "RAIL", "SHIP", "TRUCK", "MAIL", "FOB"]

T = {
    "Q1": ("""select l_returnflag, l_linestatus, sum(l_quantity) as sum_qty, sum(l_extendedprice) as sum_base_price,
 sum(l_extendedprice*(1-l_discount)) as sum_disc_price, sum(l_extendedprice*(1-l_discount)*(1+l_tax)) as sum_charge,
 avg(l_quantity) as avg_qty, avg(l_extendedprice) as avg_price, avg(l_discount) as avg_disc, count(*) as count_order
from lineitem where l_shipdate <= date '1998-12-01' - interval '{delta}' day
group by l_returnflag, l_linestatus order by l_returnflag, l_linestatus""",
           lambda r: {"delta": r.randint(60, 120)}),
    "Q3": ("""select l_orderkey, sum(l_extendedprice*(1-l_discount)) as revenue, o_orderdate, o_shippriority
from customer, orders, lineitem
where c_mktsegment = '{segment}' and c_custkey = o_custkey and l_orderkey = o_orderkey
 and o_orderdate < date '{date}' and l_shipdate > date '{date}'
group by l_orderkey, o_orderdate, o_shippriority order by revenue desc, o_orderdate, l_orderkey limit 10""",
           lambda r: {"segment": r.choice(SEGMENTS), "date": f"1995-03-{r.randint(1, 31):02d}"}),
    "Q5": ("""select n_name, sum(l_extendedprice*(1-l_discount)) as revenue
from customer, orders, lineitem, supplier, nation, region
where c_custkey = o_custkey and l_orderkey = o_orderkey and l_suppkey = s_suppkey and c_nationkey = s_nationkey
 and s_nationkey = n_nationkey and n_regionkey = r_regionkey and r_name = '{region}'
 and o_orderdate >= date '{year}-01-01' and o_orderdate < date '{year}-01-01' + interval '1' year
group by n_name order by revenue desc, n_name""",
           lambda r: {"region": r.choice(REGIONS), "year": r.randint(1993, 1997)}),
    "Q6": ("""select sum(l_extendedprice*l_discount) as revenue from lineitem
where l_shipdate >= date '{year}-01-01' and l_shipdate < date '{year}-01-01' + interval '1' year
 and l_discount between {disc} - 0.01 and {disc} + 0.01 and l_quantity < {qty}""",
           lambda r: {"year": r.randint(1993, 1997), "disc": r.randint(2, 9) / 100, "qty": r.randint(24, 25)}),
    "Q10": ("""select c_custkey, c_name, sum(l_extendedprice*(1-l_discount)) as revenue, c_acctbal, n_name, c_address, c_phone
from customer, orders, lineitem, nation
where c_custkey = o_custkey and l_orderkey = o_orderkey and o_orderdate >= date '{date}'
 and o_orderdate < date '{date}' + interval '3' month and l_returnflag = 'R' and c_nationkey = n_nationkey
group by c_custkey, c_name, c_acctbal, c_phone, n_name, c_address order by revenue desc, c_custkey limit 20""",
            lambda r: (lambda m: {"date": f"{1993 + (m - 1) // 12}-{(m - 1) % 12 + 1:02d}-01"})(r.randint(2, 25))),
    "Q12": ("""select l_shipmode,
 sum(case when o_orderpriority = '1-URGENT' or o_orderpriority = '2-HIGH' then 1 else 0 end) as high_line_count,
 sum(case when o_orderpriority <> '1-URGENT' and o_orderpriority <> '2-HIGH' then 1 else 0 end) as low_line_count
from orders, lineitem
where o_orderkey = l_orderkey and l_shipmode in ('{m1}', '{m2}') and l_commitdate < l_receiptdate
 and l_shipdate < l_commitdate and l_receiptdate >= date '{year}-01-01' and l_receiptdate < date '{year}-01-01' + interval '1' year
group by l_shipmode order by l_shipmode""",
            lambda r: (lambda m: {"m1": m[0], "m2": m[1], "year": r.randint(1993, 1997)})(r.sample(SHIPMODES, 2))),
    "Q14": ("""select 100.00 * sum(case when p_type like 'PROMO%' then l_extendedprice*(1-l_discount) else 0 end)
 / sum(l_extendedprice*(1-l_discount)) as promo_revenue
from lineitem, part
where l_partkey = p_partkey and l_shipdate >= date '{date}' and l_shipdate < date '{date}' + interval '1' month""",
            lambda r: {"date": f"{r.randint(1993, 1997)}-{r.randint(1, 12):02d}-01"}),
    "Q19": ("""select sum(l_extendedprice*(1-l_discount)) as revenue
from lineitem, part
where p_partkey = l_partkey and l_shipmode in ('AIR', 'AIR REG') and l_shipinstruct = 'DELIVER IN PERSON'
 and p_size >= 1 and p_brand in ('Brand#{b1}', 'Brand#{b2}', 'Brand#{b3}')
 and ((p_brand = 'Brand#{b1}' and p_container in ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG') and l_quantity >= {q1} and l_quantity <= {q1} + 10 and p_size <= 5)
   or (p_brand = 'Brand#{b2}' and p_container in ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK') and l_quantity >= {q2} and l_quantity <= {q2} + 10 and p_size <= 10)
   or (p_brand = 'Brand#{b3}' and p_container in ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG') and l_quantity >= {q3} and l_quantity <= {q3} + 10 and p_size <= 15))""",
            lambda r: {"b1": f"{r.randint(1, 5)}{r.randint(1, 5)}", "b2": f"{r.randint(1, 5)}{r.randint(1, 5)}",
                       "b3": f"{r.randint(1, 5)}{r.randint(1, 5)}", "q1": r.randint(1, 10), "q2": r.randint(10, 20),
                       "q3": r.randint(20, 30)}),
}
# Note on Q19: the spec's three disjuncts each repeat 'l_shipmode in (...) and l_shipinstruct = ...';
# we factor those common conjuncts out (logically equivalent) and add the implied p_brand IN list and
# p_size >= 1 so that single-table predicates are visible to every engine's planner and to the fragmenter.

ORDERED = {"Q1", "Q3", "Q5", "Q10", "Q12"}


def instance(name: str, rng: random.Random) -> str:
    tmpl, gen = T[name]
    return tmpl.format(**gen(rng))
