(*** hide ***)
#r "../../../bin/lib/netstandard2.0/FSharp.Data.SqlProvider.Common.dll"
#r "../../../bin/lib/netstandard2.0/FSharp.Data.SqlProvider.dll"
(*** hide ***)
let [<Literal>] resolutionPath = __SOURCE_DIRECTORY__ + @"/../../files/sqlite"
(*** hide ***)
let [<Literal>] connectionString = "Data Source=" + __SOURCE_DIRECTORY__ + @"\..\northwindEF.db;Version=3;Read Only=false;FailIfMissing=True;"

open FSharp.Data.Sql
open System
(*** hide ***)
type CustomOrder = {OrderId: int64; Status: string; OrderRows: (int64*int64*int16)[]; Timezone: string}
(*** hide ***)
let parseTimezoneFunction(region:string,sdate:DateTime,customer:int) = ""
(**


## How to see the SQL-clause?

To display / debug your SQL-clauses you can add a listener for your logging framework to SqlQueryEvent:
*)

FSharp.Data.Sql.Common.QueryEvents.SqlQueryEvent |> Event.add (printfn "Executing SQL: %O")

(**

The event has separate fields of Command and Parameters
for you to store your clauses with a strongly typed logging system like [Logary](https://github.com/logary/logary).
As you can see, SQLProvider does parametrized SQL. If you want to open the parameters for easier copy&paste query debugging, you can do `fun e -> e.ToRawSqlWithParamInfo()`.

# Querying
*)
type sql  = SqlDataProvider<
                Common.DatabaseProviderTypes.SQLITE,
                connectionString,
                SQLiteLibrary=Common.SQLiteLibrary.SystemDataSQLite,
                ResolutionPath = resolutionPath,
                CaseSensitivityChange = Common.CaseSensitivityChange.ORIGINAL
            >
let ctx = sql.GetDataContext()

(**



SQLProvider leverages F#'s `query {}` expression syntax to perform queries
against the database.  Though many are supported, not all LINQ expressions are.
*)

let example =
    query {
        for order in ctx.Main.Orders do
        where (order.Freight > 0m)
        sortBy order.ShipPostalCode
        skip 3
        take 4
        select (order.OrderId, order.ShipPostalCode, order.Freight)
    }

let test = example |> Seq.toArray

//If you would need the full-width order as map, you could select it and then do |> Array.map(fun i -> i.ColumnValues |> Map.ofSeq)

(**
### Recommended query style

The query is translated to SQL, so the database does the filtering, sorting, joining, grouping and counting. Write
the business rule in the query, and keep what comes back small:

- **Select what you use, typed.** Project to a tuple, an anonymous record `{| ... |}` or a domain record, not the
  whole entity (`select order`). Use a tuple or an anonymous record when the result is used on the spot; when it
  leaves the function (returned from an API, stored, shared) build your real domain type in the `select`. Whole
  entities are for rows you are about to modify. Don't pass `ColumnValues` maps around as application data.
- **Filter and sort in the query, not after it.** `where (x.Removed.IsNone)` and `sortBy x.Created` in the query
  instead of `Array.filter` / `Array.sortBy` on the fetched rows. Counts, minimums, maximums and existence are
  queries too: `Seq.lengthAsync`, `groupBy ... into g; select (g.Key, g.Max(...))`, or `Seq.tryHeadAsync` on a
  query that selects one column.
- **"IN" over a sub-query.** When the ids come from the database, don't fetch them first: leave the inner query
  unexecuted (no `Seq.toArray`) and use it directly, so one SQL statement runs (see "Nested Select Where Queries" in
  [composable queries](composable.html)). There are two ways to write the IN, and they give the same SQL:

  - The purist way, F# only: the operators `|=|` (IN) and `|<>|` (NOT IN).
  - The pragmatist way: LINQ's `.Contains` extension method (`open System.Linq`), and `not (xs.Contains x)` for NOT
    IN. It is familiar to anyone who knows LINQ, and it runs in the [mock data context](unittest.html), so the query
    can be unit-tested; the operators don't run there.

*)

let activeCustomers = query { for c in ctx.Main.Customers do where (c.Country = "UK"); select c.CustomerId }

// The purist way, no LINQ reference
let xs1 =
    query { for o in ctx.Main.Orders do
            where (o.CustomerId |=| activeCustomers)
            select (o.OrderId, o.Freight) }

// The pragmatist way, easeier to read, easier to unit-test
open System.Linq
let xs2 =
    query { for o in ctx.Main.Orders do
            where (activeCustomers.Contains o.CustomerId)
            select (o.OrderId, o.Freight) }
(**

  F#'s own `Seq.contains` is not translated to SQL.

  The sub-query selects one column that the database computes: a column, an aggregate of a groupBy
  (`select (g.Max(fun o -> o.OrderId))`, without the key), or arithmetic the provider translates. A projection
  computed in .NET, such as `g.Max(...) + 1L` or a call to your own F# function, fails with an error; select the
  column itself, or read the values first with `Seq.toArray`. A union (`xs.Union(ys).Contains x`) follows the same
  rule on both sides.
- **One query for every case of a filter.** Compute flags outside the query and test them inside it, so the same
  query can serve "all" and "one":

*)
// query parameters:
[<Literal>]
let allCountries = false // or true
[<Literal>]
let onlyCountry = "Finland" // or ""

query { for c in ctx.Main.Customers do
        where (allCountries || c.Country = onlyCountry)
        select c.CustomerId }
(**

- **No N+1.** Don't run a query per row of another query. Join, or read the children of all the parents in one
  query (`parentIds.Contains child.ParentId`, with `parentIds` a sub-query) and group them in memory.
- **Pass the data context in.** Functions that take the context as a parameter can be tested with the mock context.

*)

let item =
    query {
        for order in ctx.Main.Orders do
        where (order.Freight > 0m)
        head
    }

(**

Or async versions:
*)

let exampleAsync =
    task {
        let! res =
            query {
                for order in ctx.Main.Orders do
                where (order.Freight > 0m)
                select order
            } |> Seq.executeQueryAsync
        return res
    }

let itemAsync =
    task {
        let! item =
            query {
                for order in ctx.Main.Orders do
                where (order.Freight > 0m)
            } |> Seq.headAsync
        return item
    }

(**

If you consider using asynchronous queries, read more from the [async documentation](async.html).

**)

// Example: Complex 4-table join pattern
let complexJoinQuery =
    query {
        for customer in ctx.Main.Customers do
        join order in ctx.Main.Orders on (customer.CustomerId = order.CustomerId)
        join orderDetail in ctx.Main.OrderDetails on (order.OrderId = orderDetail.OrderId)
        join product in ctx.Main.Products on (orderDetail.ProductId = product.ProductId)
        where (customer.Country = "USA" && order.OrderDate > DateTime(2023, 1, 1))
        select (customer.ContactName, order.OrderDate, product.ProductName)
    }

(**

## Null-handling with queries

If you want to do explicit null-handling, you can use UseOptionTypes static parameter for constructor.
You have options to generate nullable fields to Option or ValueOption types.

Here is an example:

*)
type sql2  = SqlDataProvider<
                Common.DatabaseProviderTypes.SQLITE,
                connectionString,
                SQLiteLibrary=Common.SQLiteLibrary.SystemDataSQLite,
                ResolutionPath = resolutionPath,
                CaseSensitivityChange = Common.CaseSensitivityChange.ORIGINAL,
                UseOptionTypes = Common.NullableColumnType.VALUE_OPTION
            >
let ctx2 = sql2.GetDataContext()
let cutoffDate = DateTime.Today.AddDays(-7)

// Example: ValueOption patterns
let findRecentOrders =
    query {
        for order in ctx2.Main.Orders do
        where (order.ShippedDate.IsSome && order.ShippedDate.Value > cutoffDate)
        select order
    }

(**

## Locking rows for update

`Seq.lockForUpdate`, or an executor such as `Seq.lockForUpdateTryHeadAsync`, locks the rows a query reads until the
transaction ends, against two requests changing the same row at once. Most code needs no lock:
[Locking rows](locking.html) says when one is right and what it costs.

## SELECT -clause operations

You can control the execution context of the select-operations by the `GetDataContext` parameter `selectOperations`.
The LINQ-query stays the same. You have two options: DotNetSide or DatabaseSide.

This might significantly affect the size of data transferred from the database.

### SelectOperations.DotNetSide (Default)

Fetch the columns and run operations on the .NET-side.

```fsharp
    let dc = sql.GetDataContext(SelectOperations.DotNetSide) // (same as without the parameter)
    query {
        for cust in dc.Main.Customers do
        select (if cust.Country = "UK" then (cust.City)
            else ("Outside UK"))
    } |> Seq.toArray
```

```sql
SELECT
   [cust].[Country] as 'Country',
   [cust].[City] as 'City'
FROM main.Customers as [cust]
```

### SelectOperations.DatabaseSide

Execute the operations as part of SQL.
```
let dc = sql.GetDataContext(SelectOperations.DatabaseSide)
let qry =
    query {
        for cust in dc.Main.Customers do
        select (if cust.Country = "UK" then (cust.City)
            else ("Outside UK"))
    } |> Seq.toArray
```

```sql
SELECT
   CASE WHEN ([cust].[Country] = @param1) THEN
   [cust].[City]
   ELSE @param2
END as [result]
FROM main.Customers as [cust]
-- params @param1 - "UK"; @param2 - "Outside UK"
```

If your query is a sub-query (a part of a larger query), then the operations are always executed on DatabaseSide.

## Supported Query Expression Keywords

| Keyword            | Supported  |  Notes
| --------------------- |:-:|---------------------------------------|
.Contains()              |X | `open System.Linq`, in where, SQL IN-clause, nested query    |
.Concat()                |X | `open System.Linq`, SQL UNION ALL-clause                     |
.Union()                 |X | `open System.Linq`, SQL UNION-clause                         |
all	                     |X |                                                       |
averageBy                |X | Single table (1)                                       |
averageByNullable        |X | Single table (1)                                      |
contains                 |X |                                                       |
count                    |X |                                                       |
distinct                 |X |                                                       |
exactlyOne               |X |                                                       |
exactlyOneOrDefault      |X |                                                       |
exists                   |X |                                                       |
find                     |X |                                                       |
groupBy                  |x | Simple support (2) |
groupJoin                |x | Only when flattened: `for x in g` (inner join) or `for x in g.DefaultIfEmpty()` (left join), see below |
groupValBy	             |  |                                                       |
head                     |X |                                                       |
headOrDefault            |X |                                                       |
if                       |X |                                                       |
join                     |X |                                                       |
last                     |  |                                                       |
lastOrDefault            |  |                                                       |
leftOuterJoin            |x | Standard `leftOuterJoin .. into g` + `g.DefaultIfEmpty()`, see below |
let                      |x | ...but not using tmp variables in where-clauses       |
maxBy                    |X | Single table (1)                                      |
maxByNullable            |X | Single table (1)                                      |
minBy                    |X | Single table (1)                                      |
minByNullable            |X | Single table (1)                                      |
nth                      |X |                                                       |
select                   |X |                                                       |
skip                     |X |                                                       |
skipWhile                |  |                                                       |
sortBy                   |X |                                                       |
sortByDescending	     |X |                                                       |
sortByNullable           |X |                                                       |
sortByNullableDescending |X |                                                       |
sumBy                    |X | Single table (1)                                      |
sumByNullable            |X | Single table (1)                                      |
take                     |X |                                                       |
takeWhile                |  |                                                       |
thenBy	                 |X |                                                       |
thenByDescending	     |X |                                                       |
thenByNullable           |X |                                                       |
thenByNullableDescending |X |                                                       |
where                    |x | Server side variables must either be plain without .NET operations or use the supported canonical functions. |

Currently SQL-provider doesn't generate nested queries in from-clauses, the query is flattened to a single select. Nested in-clauses in where-clauses are supported.
(1) Single table: if you want multiple tables, use corresponding Seq query or async aggregates, like Seq.sumQuery or Seq.sumAsync.
(2) Very simple groupBy (and having) is supported: Single table or max 3 table joins before groupBy, with direct aggregates like `.Count()` or direct parameter calls like `.Sum(fun entity -> entity.UnitPrice)`, and max 7 key columns. No nested grouping.

### Canonical Functions

Besides that, we support these .NET-functions to transfer the logics to SQL-clauses (starting from SQLProvider version 1.0.57).
If you use these, remember to check your database indexes.


#### .NET String Functions (.NET)

| .NET          | MsSqlServer     | PostgreSql   | MySql      | Oracle      | SQLite | MSAccess| Odbc        |  Notes
|---------------|-----------------|--------------|------------|-------------|--------|---------|-------------|--------------------------|
.Substring(x)   | SUBSTRING       | SUBSTRING    | MID        | SUBSTR      | SUBSTR | Mid     | SUBSTRING   | Start position may vary (0 or 1 based.) |
.ToUpper()      | UPPER           | UPPER        | UPPER      | UPPER       | UPPER  | UCase   | UCASE       |                 |
.ToLower()      | LOWER           | LOWER        | LOWER      | LOWER       | LOWER  | LCase   | LCASE       |                 |
.Trim()         | LTRIM(RTRIM)    | TRIM(BOTH...)| TRIM       | TRIM        | TRIM   | Trim    | LTRIM(RTRIM)|                 |
.Length()       | DATALENGTH      | CHAR_LENGTH  | CHAR_LENGTH| LENGTH      | LENGTH | Len     | CHARACTER_LENGTH |            |
.Replace(a,b)   | REPLACE         | REPLACE      | REPLACE    | REPLACE     | REPLACE| Replace | REPLACE     |                 |
.IndexOf(x)     | CHARINDEX       | STRPOS       | LOCATE     | INSTR       | INSTR  | InStr   | LOCATE      |                 |
.IndexOf(x, i)  | CHARINDEX       |              | LOCATE     | INSTR       |        | InStr   | LOCATE      |                 |
(+)             | `+`             | `||`         | CONCAT     | `||`        | `||`   | &       | CONCAT      |                 |

In where-clauses you can also use `.Contains("...")`, `.StartsWith("...")` and `.EndsWith("...")`, which are translated to
corresponding `LIKE`-clauses (e.g. StartsWith("abc") is `LIKE ('asdf%')`.

`Substring(startpos,length)` is supported. IndexOf with length parameter is supported except PostgreSql and SQLite.

Operations do support parameters to be either constants or other SQL-columns (e.g. `x.Substring(x.Length() - 1)`).


#### .NET DateTime Functions

| .NET           | MsSqlServer    | PostgreSql| MySql    | Oracle    | SQLite  | MSAccess  | Odbc       | Notes
|----------------|----------------|-----------|----------|-----------|---------|-----------|------------|-------------------|
.Date            | CAST(AS DATE)  | DATE_TRUNC| DATE     | TRUNC     | STRFTIME| DateValue(Format)| CONVERT(SQL_DATE)  |   |
.Year            | YEAR           | DATE_PART | YEAR     | EXTRACT   | STRFTIME| Year      | YEAR       |   |
.Month           | MONTH          | DATE_PART | MONTH    | EXTRACT   | STRFTIME| Month     | MONTH      |   |
.Day             | DAY            | DATE_PART | DAY      | EXTRACT   | STRFTIME| Day       | DAYOFMONTH |   |
.Hour            | DATEPART HOUR  | DATE_PART | HOUR     | EXTRACT   | STRFTIME| Hour      | HOUR       |   |
.Minute          | DATEPART MINUTE| DATE_PART | MINUTE   | EXTRACT   | STRFTIME| Minute    | MINUTE     |   |
.Second          | DATEPART SECOND| DATE_PART | SECOND   | EXTRACT   | STRFTIME| Second    | SECOND     |   |
.Subtract(y).Days | DATEDIFF      | y-x       | DATEDIFF | y-x       | x-y     | DateDiff  | DATEDIFF   |   |
.Subtract(y).Seconds| TIMESTAMPDIFF| EXTRACT(EPOCH)| TIMESTAMPDIFF| y-x| x-y   | DateDiff  | DATEDIFF   |   |
.AddYears(i)     | DATEADD YEAR   | + INTERVAL| DATE_ADD | + INTERVAL| DATETIME| DateAdd   |            |   |
.AddMonths(i)    | DATEADD MONTH  | + INTERVAL| DATE_ADD | + INTERVAL| DATETIME| DateAdd   |            |   |
.AddDays(f)      | DATEADD DAY    | + INTERVAL| DATE_ADD | + INTERVAL| DATETIME| DateAdd   |            |   |
.AddHours(f)     | DATEADD HOUR   | + INTERVAL| DATE_ADD | + INTERVAL| DATETIME| DateAdd   |            |   |
.AddMinutes(f)   | DATEADD MINUTE | + INTERVAL| DATE_ADD | + INTERVAL| DATETIME| DateAdd   |            |   |
.AddSeconds(f)   | DATEADD SECOND | + INTERVAL| DATE_ADD | + INTERVAL| DATETIME| DateAdd   |            |   |

AddYears, AddDays and AddMinutes parameters can be either constant or other SQL-column, except in SQLite which supports only constant.
AddMonths, AddHours and AddSeconds support only constants for now.
Odbc standard doesn't seem to have a date-add functionality.
.NET has float parameters on some time-functions like AddDays, but SQL may ignore the decimal fraction.


#### Numerical Functions (e.g. Microsoft.FSharp.Core.Operators)

| .NET          | MsSqlServer| PostgreSql| MySql   | Oracle| SQLite     | MSAccess| Odbc     |  Notes
|---------------|------------|-----------|---------|-------|------------|---------|----------|-------------------|
abs(i)          | ABS        | ABS       | ABS     | ABS   | ABS        | Abs     | ABS      |   |
ceil(i)         | CEILING    | CEILING   | CEILING | CEIL  | CAST + 0.5 | Fix+1   | CEILING  |   |
floor(i)        | FLOOR      | FLOOR     | FLOOR   | FLOOR | CAST AS INT| Int     | FLOOR    |   |
round(i)        | ROUND      | ROUND     | ROUND   | ROUND | ROUND      | Round   | ROUND    |   |
Math.Round(i,x) | ROUND      | ROUND     | ROUND   | ROUND | ROUND      | Round   | ROUND    |   |
truncate(i)     | TRUNCATE   | TRUNC     | TRUNCATE| TRUNC |            | Fix     | TRUNCATE |   |
sqrt(i)         | SQRT       | SQRT      | SQRT    | SQRT  | SQRT       | Sqr     | SQRT     |   |
sin(i)          | SIN        | SIN       | SIN     | SIN   | SIN        | SIN     | SIN      |   |
cos(i)          | COS        | COS       | COS     | COS   | COS        | COS     | COS      |   |
tan(i)          | TAN        | TAN       | TAN     | TAN   | TAN        | TAN     | TAN      |   |
asin(i)         | ASIN       | ASIN      | ASIN    | ASIN  | ASIN       |         | ASIN     |   |
acos(i)         | ACOS       | ACOS      | ACOS    | ACOS  | ACOS       |         | ACOS     |   |
atan(i)         | ATAN       | ATAN      | ATAN    | ATAN  | ATAN       | Atn     | ATAN     |   |
Math.Max(x,y)   | SELECT(MAX) | GREATEST  | GREATEST| GREATEST| MAX      | iif(x>y,x,y)| GREATEST     |   |
Math.Min(x,y)   | SELECT(MIN) | LEAST     | LEAST   | LEAST | MIN        | iif(x<y,x,y)| LEAST     |   |
Math.Pow(x,y)   | POWER(x,y) | POWER(x,y) | POWER(x,y) | POWER(x,y) |    | x^y    | POWER(x,y) |   |
(+)             | +          | +         | +       | +     | +          | +       | +        |   |
(-)             | -          | -         | -       | -     | -          | -       | -        |   |
(&#42;)        | *          | *         | *       | *     | *          | *       | *        |   |
(/)             | /          | /         | /       | /     | /          | /       | /        |   |
(%)             | %          | %         | %       | %     | %          | %       | %        |   |

SQL Engine operations may differ from .NET ones, for example `Math.Round` in .NET (banker's rounding).

Microsoft SQL Server doesn't have Greatest and Least functions, so that will be done via nested SQL clause: (select max(v) from (values (x), (y)) as value(v))
It might also not be standard ODBC, but it should work e.g. on Amazon Redshift.

#### Condition operations and others

| .NET            | MsSqlServer| PostgreSql| MySql    | Oracle   | SQLite   | MSAccess  | Odbc     | Notes
|-----------------|------------|-----------|----------|----------|----------|-----------|----------|---------------|
.ToString()       | CAST(NVARCHAR)| ::varchar| CAST(CHAR)| CAST(VARCHAR)| CAST(TEXT)| CStr| CONVERT|   |
if x then y else z| CASE WHEN  | CASE WHEN | IF(x,y,z)| CASE WHEN| CASE WHEN| iif(x,y,z)| CASE WHEN|   |

If the condition does not use SQL columns, it will be parsed before creating SQL.
If the condition is containing columns, it will be parsed into SQL.

If the condition is the result of projection (the final select clause),
it may be parsed after execution of the SQL, depending on the parameter setting `selectOperations`.

#### Aggregate Functions

Also, you can use these to return an aggregated value, or in a group-by-clause:

| .NET          | MsSqlServer| PostgreSql| MySql   | Oracle   | SQLite | MSAccess| Odbc     |  Notes
|---------------|------------|-----------|---------|----------|--------|---------|----------|--------------------|
count           | COUNT      | COUNT     | COUNT   | COUNT    | COUNT  | COUNT   | COUNT    |   |
sum             | SUM        | SUM       | SUM     | SUM      | SUM    | SUM     | SUM      |   |
min             | MIN        | MIN       | MIN     | MIN      | MIN    | MIN     | MIN      |   |
max             | MAX        | MAX       | MAX     | MAX      | MAX    | MAX     | MAX      |   |
average         | AVG        | AVG       | AVG     | AVG      | AVG    | AVG     | AVG      |   |
StdDev          | STDEV      | STDDEV    | STDDEV  | STDDEV   |        | STDEV   | STDEV    |   |
Variance        | VAR        | VARIANCE  | VARIANCE| VARIANCE |        | DVAR    | VAR      |   |

`StdDev`, `Variance` are located in FSharp.Data.Sql.Operators namespace and also Seq.stdDevAsync and Seq.varianceAsync.
Others can be used from List, Seq and Array modules, or Seq.countAsync, Seq.sumAsync, Seq.minAsync, Seq.maxAsync, Seq.averageAsync.

*)

(**

## More details

By default, `query { ... }` is `IQueryable<T>`, which is lazy. To execute the query you have to do `Seq.toList`, `Seq.toArray`, or perform some corresponding operations. If you don't do that, but just continue inside another `query { ... }` or use System.Linq `.Where(...)` etc, that will still be combined to the same SQL-query.

There are some limitations to the complexity of your queries but for example
this is still ok and will give you a very simple select-clause:

*)

let randomBoolean =
    let r = Random()
    fun () -> r.NextDouble() > 0.5
let c1 = randomBoolean()
let c2 = randomBoolean()
let c3 = randomBoolean()

let sample =
    query {
        for order in ctx.Main.Orders do
        where ((c1 || order.Freight > 0m) && c2)
        let x = "Region: " + order.ShipAddress
        select (x, if c3 then order.ShipCountry else order.ShipRegion)
    } |> Seq.toArray

(**
It can be for example (but it can also leave [Freight]-condition away and select ShipRegion instead of ShipAddress, depending on your random values):

```sql
    SELECT
        [_arg2].[ShipAddress] as 'ShipAddress',
        [_arg2].[ShipCountry] as 'ShipCountry'
    FROM main.Orders as [_arg2]
    WHERE (([_arg2].[Freight]> @param1))
```

## Expressions

These operators perform no specific function in the code itself. Instead, they
are placeholders replaced by their database-specific server-side operations.
Their utility is in forcing the compiler to check against the correct types.

*)

let bergs = ctx.Main.Customers.Individuals.BERGS


(**
### Operators

You can find some custom operators `using FSharp.Data.Sql`:

* `|=|` (In set: the purist way; LINQ's `xs.Contains x` is the pragmatist way, gives the same SQL and also runs in the mock context)
* `|<>|` (Not in set; with LINQ, `not (xs.Contains x)`)
* `=%` (Like)
* `<>%` (Not like)
* `!!` (Left join: the joined entity is populated with default values when there is no match)

### Left outer joins

There are two ways to do a `LEFT OUTER JOIN`:

The standard F# `leftOuterJoin ... into g` query operator (with `g.DefaultIfEmpty()`) is supported.
When there is no matching row the joined columns are `None` (under `UseOptionTypes`) / default, and
the joined entity itself is `null` if you select it whole:

```fsharp
let res =
    query {
        for cust in ctx.Main.Customers do
        leftOuterJoin order in ctx.Main.Orders on (cust.CustomerId = order.CustomerId) into result
        for order in result.DefaultIfEmpty() do
        select (cust.CustomerId, order.OrderDate) // OrderDate is None / default when the customer has no orders
    }
```

Alternatively the `!!` operator does an inline left join, but (unlike the form above) the joined
entity is populated with default values rather than being null when there is no match.

The classic anti-join ("customers without orders") works by filtering the left-joined side with
`IS NULL`, which under `UseOptionTypes` is an `IsNone` check:

```fsharp
let customersWithoutOrders =
    query {
        for cust in ctx.Main.Customers do
        leftOuterJoin order in ctx.Main.Orders on (cust.CustomerId = order.CustomerId.Value) into result
        for order in result.DefaultIfEmpty() do
        where (order.CustomerId.IsNone)
        select cust.CustomerId
    }
```

Notes and limitations:

* `groupJoin ... into g` followed by `for x in g do` is supported and behaves as an inner join.
  Followed by `for x in g.DefaultIfEmpty() do` it is a left outer join, the same as `leftOuterJoin`.
  Aggregating the group itself (e.g. `select (c, g.Count())`) is not supported - use `groupBy`
  for aggregates.
* A `groupBy` after a `leftOuterJoin` follows SQL semantics: <code>COUNT(&#42;)</code> counts the unmatched
  NULL row, so a customer with no orders gets count 1, not 0.
* `DefaultIfEmpty(customDefaultValue)` is not supported; only the parameterless form is.
* A filtered sub-query is not supported as a left-join destination (the filter would belong in
  the JOIN's `ON` clause, which is not yet generated).

## Best practices working with queries

### When using Option types, check IsSome in where-clauses.

You may want to use the F# Option to represent database null, with SQLProvider
static constructor parameter `UseOptionTypes = true`.
Database null-checking is done with `x IS NULL`.
With option types, the easiest way to do that is to check `IsSome` and `IsNone`:

```fsharp
let result =
    query {
        for order in ctx.Main.Orders do
        where (
            order.ShippedDate.IsSome &&
            order.ShippedDate.Value.Year = 2015)
        select (order.OrderId, order.Freight)
    } |> Array.executeQueryAsync
```

### Using booleans and simple variables (from outside a scope) in where-clauses

This is how you make your code easier to read when you have multiple code paths.
SQLProvider will optimize the SQL-clause before sending it to the database,
so it will still be simple.

Consider how clean is this source-code compared to others with similar logic:

*)
open System.Linq
let getOrders(futureOrders:bool, shipYears:int list) =

    let today = DateTime.UtcNow.Date
    let pastOrders = not futureOrders
    let noYearFilter = shipYears.IsEmpty

    let result =
        query {
            for order in ctx.Main.Orders do
            where (
                (noYearFilter || shipYears.Contains(order.ShippedDate.Year))
                &&
                ((futureOrders && order.OrderDate > today) ||
                 (pastOrders   && order.OrderDate <= today))
            )
            select (order.OrderId, order.Freight)
        } |> Array.executeQueryAsync
    result

(**

<details>
  <summary>Technical details</summary>

  This is what happens behind the scenes:

![1. Evaluate what we can do on the .NET side to short-circuit the SQL, 2. Optimize with Boolean algebra what is not needed, 3. Gather AST and translate to SQL](https://raw.githubusercontent.com/fsprojects/SQLProvider/master/docs/files/where.png "1. Evaluate what we can on the .NET side to short-circuit the SQL, 2. Optimize with Boolean algebra what is not needed, 3. Gather AST and translate to SQL")

  The F# query syntax is LINQ Abstract Syntax Tree (AST), and SQLProvider does process those on querying.

![Operations that can be done on .NET side vs. Operations translated to SQL](https://raw.githubusercontent.com/fsprojects/SQLProvider/master/docs/files/linq-ast.png "Operations that can be done on .NET side vs. Operations translated to SQL")

</details>


### Don't select all the fields if you don't need them

In general, you should select only the columns you need
and only a whole object if you update its fields.

*)

// Select all the fields from a table, basically:
// SELECT TOP 1 Address, City, CompanyName,
//      ContactName, ContactTitle, Country,
//      CustomerID, Fax, Phone, PostalCode,
//      Region FROM main.Customers
let selectFullObject =
    query {
        for customer in ctx.Main.Customers do
        select customer
    } |> Seq.tryHeadAsync

// Select only two fields, basically:
// SELECT TOP 1 Address, City FROM main.Customers
let selectSmallObject =
    query {
        for customer in ctx.Main.Customers do
        select (customer.Address, customer.City)
    } |> Seq.tryHeadAsync

(**

If you still want the whole objects and return those to a client
as untyped records, you can use `ColumnValues |> Map.ofSeq`:

*)

let someQuery =
    query {
        for customer in ctx.Main.Customers do
        //where(...)
        select customer
    } |> Seq.toArray

someQuery |> Array.map(fun c -> c.ColumnValues |> Map.ofSeq)

(**

F# Map values are accessed like this: `myItem.["City"]`


### Using code logic in select-clause

Feel free to insert non-Sql syntax to select-clauses.
They will be parsed business-logic side!

*)

let fetchOrders customerZone =
    let currentDate = DateTime.UtcNow.Date
    query {
        for order in ctx.Main.Orders do
        // where(...)
        select {
            OrderId = order.OrderId
            Timezone =
                parseTimezoneFunction(order.ShipRegion, order.ShippedDate, customerZone);
            Status =
                if order.ShippedDate > currentDate then "Shipped"
                elif order.OrderDate > currentDate then "Ordered"
                elif order.RequiredDate > currentDate then "Late"
                else "Waiting"
            OrderRows = [||];
        }
    } |> Seq.toArray

(**

You can't have a `let` inside a select, but you can have custom function calls like
`parseTimezoneFunction` here. Just be careful; they are executed separately for each result item.
So, if you also want SQL to execute there, doing a separate function and taking
a collection as a parameter is better. See below.


### Using one sub-query to populate items

Sometimes, you want to fetch efficiently sub-items, like
"Give me all orders with their order-rows"

In the previous example, we fetched OrderRows as an empty array.
Now, we populate those with one query in an immutable way:

*)

let orders = fetchOrders 123

let orderIds =
    orders
    |> Array.map(fun o -> o.OrderId)
    |> Array.distinct

// Fetch all rows with one query
let subItems =
    query {
        for row in ctx.Main.OrderDetails do
        where (orderIds.Contains row.OrderId)
        select (row.OrderId, row.ProductId, row.Quantity)
    } |> Seq.toArray

let ordersWithDetails =
    orders
    |> Array.map(fun order ->
        {order with
            // Match the corresponding sub items
            // to a parent item's colleciton:
            OrderRows =
                subItems
                |> Array.filter(fun (orderId,_,_) ->
                    order.OrderId = orderId)
                })

(**

### How to deal with large IN-queries?

The previous query had `orderIds.Contains(row.OrderId)`.
This is fine if your collection has 50 items. But what if there are 5000 orderIds?
SQL-IN will fail. You have two easy options to deal with that.

#### Chunk your collection:

F# has built-in chunkBySize function!

*)

let chunked = orderIds |> Array.chunkBySize 100

for chunk in chunked do
    let all =
        query {
            for row in ctx.Main.OrderDetails do
            where (chunk.Contains row.OrderId)
            select row
        } |> Seq.toArray

    all |> Array.iter(fun row -> row.Discount <- 0.1)
    ctx.SubmitUpdates()

(**

#### Creating a nested query

By leaving the last `|> Seq.toArray` away from your main query, you create a lazy
`IQueryable<...>`-query. This means your IN-objects are not fetched from
the database but are actually formed as a nested query.

*)
let nestedOrders =
    query {
        for order in ctx.Main.Orders do
        // where(...)
        select order.OrderId
    }

let subItemsAll =
    query {
        for row in ctx.Main.OrderDetails do
        where (nestedOrders.Contains row.OrderId)
        select (row.OrderId, row.ProductId, row.Quantity)
    } |> Seq.toArray

// similar as previous fetchOrders
let fetchOrders2 customerZone =
    let currentDate = DateTime.UtcNow.Date
    query {
        for order in ctx.Main.Orders do
        // where(...)
        select {
            OrderId = order.OrderId
            Timezone =
                parseTimezoneFunction(order.ShipRegion, order.ShippedDate, customerZone);
            Status =
                if order.ShippedDate > currentDate then "Shipped"
                elif order.OrderDate > currentDate then "Ordered"
                elif order.RequiredDate > currentDate then "Late"
                else "Waiting"
            OrderRows =
                subItemsAll |> (Array.filter(fun (orderId,_,_) ->
                    order.OrderId = orderId));
        }
    } |> Seq.toArray

(**

That way, the order hit count doesn't matter as the database takes care of it.

### Group-by and more complex query scenarios

One problem with SQLProvider is that monitoring the SQL-clause performance hitting
database indexes is hard to track. So **the best way to handle complex SQL
is to create a database view and query that from SQLProvider**.

Still, if you want to use LINQ groupBy, this is how it's done:

*)

let freightsByCity =
    query {
        for o in ctx.Main.Orders do
        //where (...)
        groupBy o.ShipCity into cites
        select (cites.Key, cites.Sum(fun order -> order.Freight))
    } |> Array.executeQueryAsync

(**

Group-by support is limited, mostly for single tables only.
F# Linq query syntax doesn't support doing `select count(1), sum(UnitPrice) from Products`
but you can group by a constant to get that:

*)

let qry =
    query {
        for p in ctx.Main.Products do
        groupBy 1 into g
        select (g.Count(), g.Sum(fun p -> p.UnitPrice))
    } |> Seq.head

(**

For more info, see:

 * [Composable Query](composable.html)
 * [Mapping to record types](mappers.html)
 * [CRUD operations](crud.html)
 * [Sample queries](https://github.com/fsprojects/SQLProvider/blob/master/tests/SqlProvider.Tests/Readme.md)

*)
