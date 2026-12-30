#if INTERACTIVE
#I @"../../bin/lib/netstandard2.0/"
#r "FSharp.Data.SqlProvider.Common.dll"
#r "FSharp.Data.SqlProvider.dll"
#r @"../../packages/tests/NUnit/lib/netstandard2.0/nunit.framework.dll"
#else
module QueryTests
#endif

open System
open FSharp.Data.Sql
open System.Linq
open System.Threading.Tasks
open NUnit.Framework

// System.Data.Sqlite connection string:
#if NETFRAMEWORK
[<Literal>]
let connectionString =  @"Data Source=" + __SOURCE_DIRECTORY__ + @"/db/northwindEF.db;Version=3;Read Only=false;FailIfMissing=True;"
[<Literal>]
let sqliteLib = Common.SQLiteLibrary.SystemDataSQLite
#else
[<Literal>]
let connectionString =  @"Data Source=" + __SOURCE_DIRECTORY__ + @"/db/northwindEF.db"
[<Literal>]
let sqliteLib = Common.SQLiteLibrary.MicrosoftDataSqlite
#endif

// Microsoft.Data.Sqlite connection string:
//[<Literal>]
//let connectionString =  @"Data Source=" + __SOURCE_DIRECTORY__ + @"/db/northwindEF.db"

[<Literal>]
let resolutionPath = __SOURCE_DIRECTORY__ + "/libs"

// If you want to run these in Visual Studio Test Explorer, please install:
// Tools -> Extensions and Updates... -> Online -> NUnit Test Adapter for Visual Studio
// http://nunit.org/index.php?p=vsTestAdapter&r=2.6.4

type sql = SqlDataProvider<Common.DatabaseProviderTypes.SQLITE,
                           connectionString,
                           CaseSensitivityChange=Common.CaseSensitivityChange.ORIGINAL,
                           ResolutionPath = resolutionPath,
                           //SQLiteLibrary=Common.SQLiteLibrary.MicrosoftDataSqlite
                           SQLiteLibrary=sqliteLib>

FSharp.Data.Sql.Common.QueryEvents.SqlQueryEvent |> Event.add (printfn "Executing SQL: %O")
let inline isNull (x:^T when ^T : not struct) = obj.ReferenceEquals (x, null)   

let isMono = Type.GetType ("Mono.Runtime") <> null

[<Test>]
let ``simple select with contains query``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            select cust.CustomerId
            contains "ALFKI"
        }
    Assert.IsTrue(qry)    

[<Test ; SqlCheck.ExpectSql("WHERE")>]
let ``simple select with tuple by the new projections``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where (cust.CustomerId = "ALFKI")
            select (cust.CustomerId, cust.City)
        } |> Seq.toList
    let firstId = qry |> List.head |> fst
    Assert.AreEqual("ALFKI", firstId)

[<Test ; SqlCheck.ExpectSql("WHERE")>]
let ``simple select with anon-record by the new projections``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where (cust.CustomerId = "ALFKI")
            select {| B = cust.City; A = cust.CustomerId; C = "" |}
        } |> Seq.toList
    let firstItm = qry |> List.head
    Assert.AreEqual("ALFKI", firstItm.A)

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple select with contains query with where``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where (cust.City <> "")
            select cust.CustomerId
            contains "ALFKI"
        }
    Assert.IsTrue(qry)    

[<Test>]
let ``simple select with contains query when not exists``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            select cust.CustomerId
            contains "ALFKI2"
        }
    Assert.IsFalse(qry)    

[<Test ; SqlCheck.ExpectSql("COUNT(")>]
let ``simple select with count``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            select cust.CustomerId
            count
        }
    Assert.AreEqual(91, qry)   

[<Test ; SqlCheck.ExpectSql("DISTINCT", "COUNT(")>] // Generates COUNT(DISTINCT CustomerId)
let ``simple select with distinct count``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            select cust.CustomerId
            distinct
            count
        }
    Assert.AreEqual(91, qry)   

[<Test; Ignore("AVG-DISTINCT not supported. Generates 'DISTINCT AVG(UnitPrice)' where maybe should generate 'AVG(DISTINCT UnitPrice)' ")>]
let ``simple select with distinct avg``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for o in dc.Main.OrderDetails do
            distinct
            averageBy o.UnitPrice
        }
    Assert.AreEqual(91, qry)

[<Test ; SqlCheck.ExpectSql("LIMIT 1|TOP 1|FETCH NEXT 1")>]
let ``simple select with read only context``() =

    let dc2 = sql.GetReadOnlyDataContext()
    // dc2 doesn't contain SubmitUpdates()
    // This helps you to segregate read and write operations

    let res = 
        query {
            for cust in dc2.Main.Customers do
            take 1
            select cust
        } |> Seq.head

    try
        // Trying to modify will throw an exception
        res.City <- "modified"
    with
    | _ ->
        Assert.True true

[<Test ; SqlCheck.ExpectSql("LIMIT 1|TOP 1|FETCH NEXT 1")>]
let ``simple select with read only context should contain the same types for easier code share``() =
    let getCust customers =
        let res = 
            query {
                for cust in customers do
                take 1
                select cust
            } |> Seq.toArray
        res

    let dc1 = sql.GetDataContext()
    let dc2 = sql.GetReadOnlyDataContext()

    let c1 = getCust dc1.Main.Customers
    let c2 = getCust dc2.Main.Customers

    CollectionAssert.IsNotEmpty c1
    CollectionAssert.IsNotEmpty c2
    let sameTypes = c1.[0].GetType() = c2.[0].GetType()
    Assert.IsTrue sameTypes

    // Also can be passed as readonly
    let dc3 = dc1.AsReadOnly()
    let res2 = 
        query {
            for cust in dc3.Main.Customers do
            take 1
            select cust
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty res2

[<Test; Ignore("Not Supported")>]
let ``simple select with last``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            sortBy cust.CustomerId
            select cust.CustomerId
            last
        }
    Assert.AreEqual("WOLZA", qry)   

[<Test; Ignore("Not Supported")>]
let ``simple select with last or default when not exists``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where (cust.CustomerId = "ZZZZ")
            select cust.CustomerId
            lastOrDefault
        }
    Assert.AreEqual(null, qry)   

[<Test>]
let ``simple exists when exists``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            exists (cust.CustomerId = "WOLZA")
        }
    Assert.AreEqual(true, qry)  

[<Test; Ignore("Not Supported")>]
let ``simple select with last or default when exists``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where (cust.CustomerId = "WOLZA")
            select cust.CustomerId
            lastOrDefault
        }
    Assert.AreEqual("WOLZA", qry)  

[<Test ; SqlCheck.ExpectSql("WHERE")>]
let ``simple select with exactly one``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where (cust.CustomerId = "ALFKI")
            select cust.CustomerId
            exactlyOne
        }
    Assert.AreEqual("ALFKI", qry)  

[<Test ; SqlCheck.ExpectSql("WHERE", "JOIN")>]
let ``option from join select with exactly one``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            join ord in dc.Main.Orders on (cust.CustomerId = ord.CustomerId)
            where (cust.CustomerId = "ALFKI" && ord.OrderId = (int64 10643))
            select (Some (cust, ord))
            exactlyOneOrDefault
        } 

    match qry with
    | Some(cust, ord) ->
        let pid = cust.CustomerId
        let ordId = ord.OrderId
        Assert.AreEqual("ALFKI",pid)
        Assert.AreEqual(10643,ordId)
    | None ->
        Assert.Fail()

[<Test; SqlCheck.ExpectSql("WHERE", "JOIN")>]
let ``over 8 joins test``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            join ord1 in dc.Main.Orders on (cust.CustomerId = ord1.CustomerId)
            join ord2 in dc.Main.Orders on (cust.CustomerId = ord2.CustomerId)
            join ord3 in dc.Main.Orders on (cust.CustomerId = ord3.CustomerId)
            join ord4 in dc.Main.Orders on (cust.CustomerId = ord4.CustomerId)
            join ord5 in dc.Main.Orders on (cust.CustomerId = ord5.CustomerId)
            join ord6 in dc.Main.Orders on (cust.CustomerId = ord6.CustomerId)
            join ord7 in dc.Main.Orders on (cust.CustomerId = ord7.CustomerId)
            join ord8 in dc.Main.Orders on (cust.CustomerId = ord8.CustomerId)
            join ord9 in dc.Main.Orders on (cust.CustomerId = ord9.CustomerId)
            where (cust.CustomerId = "ALFKI"
                && ord1.OrderId = 10643L && ord2.OrderId = 10643L && ord3.OrderId = 10643L
                && ord4.OrderId = 10643L && ord5.OrderId = 10643L && ord6.OrderId = 10643L
                && ord7.OrderId = 10643L && ord8.OrderId = 10643L && ord9.OrderId = 10643L
                )
            select (Some (cust, ord9))
            exactlyOneOrDefault
        } 

    match qry with
    | Some(cust, ord) ->
        let pid = cust.CustomerId
        let ordId = ord.OrderId
        Assert.AreEqual("ALFKI",pid)
        Assert.AreEqual(10643,ordId)
    | None ->
        Assert.Fail()

[<Test; SqlCheck.ExpectSql("WHERE", "JOIN", "LEFT OUTER JOIN|LEFT JOIN")>]
let ``outer join with inner join test``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            join ord1 in dc.Main.Orders on (cust.CustomerId = ord1.CustomerId)
            join ord2 in (!!) dc.Main.Orders on (cust.CustomerId = ord2.CustomerId)
            for ord3 in ord2.``main.OrderDetails by OrderID`` do
            join ord4 in (!!) dc.Main.Orders on (ord2.CustomerId = ord4.CustomerId)
            where (cust.CustomerId = "ALFKI"
                && ord1.OrderId = 10643L && ord2.OrderId = 10643L && ord3.OrderId = 10643L
                && ord4.OrderId = 10643L
                )
            select (Some (cust, ord1))
            head
        } 

    Assert.AreNotEqual(None,qry)

[<Test; SqlCheck.ExpectSql("WHERE", "LEFT OUTER JOIN|LEFT JOIN")>]
let ``leftOuterJoin yields null entity for unmatched row``() =
    let dc = sql.GetDataContext()
    // When the whole joined entity is selected, it must be null for customers with no orders.
    let res =
        query {
            for cust in dc.Main.Customers do
            leftOuterJoin order in dc.Main.Orders on (cust.CustomerId = order.CustomerId) into result
            for order in result.DefaultIfEmpty() do
            where (cust.CustomerId = "FISSA" || cust.CustomerId = "ALFKI")
            select (cust.CustomerId, order)
        } |> Seq.toArray
    let fissa = res |> Array.filter (fun (c,_) -> c = "FISSA")
    Assert.AreEqual(1, fissa.Length)
    Assert.IsTrue(obj.ReferenceEquals(snd fissa.[0], null), "unmatched left-join entity should be null")
    let alfki = res |> Array.filter (fun (c,_) -> c = "ALFKI")
    Assert.AreEqual(6, alfki.Length)
    Assert.IsTrue(alfki |> Array.forall (fun (_,o) -> not (obj.ReferenceEquals(o, null))))

[<Test; SqlCheck.ExpectSql("LEFT OUTER JOIN|LEFT JOIN")>]
let ``leftOuterJoin chained over three tables``() =
    let dc = sql.GetDataContext()
    // Two chained left joins: Customers -> Orders -> OrderDetails. Equivalent to a SQL
    // LEFT JOIN ... LEFT JOIN, so the row count matches and no-order customers still appear.
    let res =
        query {
            for cust in dc.Main.Customers do
            leftOuterJoin order in dc.Main.Orders on (cust.CustomerId = order.CustomerId) into ords
            for order in ords.DefaultIfEmpty() do
            leftOuterJoin od in dc.Main.OrderDetails on (order.OrderId = od.OrderId) into dets
            for od in dets.DefaultIfEmpty() do
            select (cust.CustomerId, order.OrderId, od.ProductId)
        } |> Seq.toArray
    Assert.AreEqual(2142, res.Length)
    // FISSA has no orders: exactly one row (with defaulted order/detail keys).
    Assert.AreEqual(1, res |> Array.filter (fun (c,_,_) -> c = "FISSA") |> Array.length)
    // ALFKI's 6 orders have 12 order-detail lines in total.
    Assert.AreEqual(12, res |> Array.filter (fun (c,_,_) -> c = "ALFKI") |> Array.length)

[<Test; SqlCheck.ExpectSql("JOIN", "LEFT OUTER JOIN|LEFT JOIN")>]
let ``leftOuterJoin after an inner join``() =
    let dc = sql.GetDataContext()
    let res =
        query {
            for cust in dc.Main.Customers do
            join order in dc.Main.Orders on (cust.CustomerId = order.CustomerId)
            leftOuterJoin emp in dc.Main.Employees on (order.EmployeeId = emp.EmployeeId) into emps
            for emp in emps.DefaultIfEmpty() do
            select (cust.CustomerId, order.OrderId, emp)
        } |> Seq.toArray
    // The INNER JOIN keeps one row per order with a known customer; the LEFT JOIN must not
    // drop the orders whose EmployeeId has no match, it nulls the employee instead.
    Assert.AreEqual(823, res.Length)
    Assert.AreEqual(72, res |> Array.filter (fun (_,_,e) -> obj.ReferenceEquals(e, null)) |> Array.length)

[<Test; SqlCheck.ExpectSql("GROUP BY", "LEFT OUTER JOIN|LEFT JOIN")>]
let ``leftOuterJoin with groupBy over the outer table``() =
    let dc = sql.GetDataContext()
    let res =
        query {
            for cust in dc.Main.Customers do
            leftOuterJoin order in dc.Main.Orders on (cust.CustomerId = order.CustomerId) into result
            for order in result.DefaultIfEmpty() do
            groupBy cust.CustomerId into g
            select (g.Key, g.Count())
        } |> Seq.toArray |> Map.ofArray
    // Every customer appears, even those without orders.
    Assert.AreEqual(91, res.Count)
    Assert.AreEqual(6, res.["ALFKI"])
    // Standard SQL semantics: COUNT(*) over a left join counts the unmatched NULL row,
    // so a customer with no orders has count 1, not 0.
    Assert.AreEqual(1, res.["FISSA"])

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``groupJoin flattened without DefaultIfEmpty behaves as an inner join``() =
    let dc = sql.GetDataContext()
    let res =
        query {
            for cust in dc.Main.Customers do
            groupJoin order in dc.Main.Orders on (cust.CustomerId = order.CustomerId) into result
            for order in result do
            where (cust.CustomerId = "ALFKI" || cust.CustomerId = "FISSA")
            select (cust.CustomerId, order.OrderId)
        } |> Seq.toArray
    // FISSA has no orders and is dropped: without DefaultIfEmpty this flattening is an inner join.
    Assert.AreEqual(6, res.Length)
    Assert.IsTrue(res |> Array.forall (fun (c,_) -> c = "ALFKI"))

[<Test; SqlCheck.ExpectSql("LEFT OUTER JOIN|LEFT JOIN")>]
let ``groupJoin flattened with DefaultIfEmpty is a left outer join``() =
    // Issue #886: the same rows as leftOuterJoin, and a null entity for customers with no orders.
    let dc = sql.GetDataContext()
    let res =
        query {
            for cust in dc.Main.Customers do
            groupJoin order in dc.Main.Orders on (cust.CustomerId = order.CustomerId) into result
            for order in result.DefaultIfEmpty() do
            select (cust.CustomerId, order)
        } |> Seq.toArray
    Assert.AreEqual(826, res.Length)
    CollectionAssert.AreEquivalent(
        [|"FISSA"; "PARIS"; "WOLZA"|],
        res |> Array.filter (fun (_,o) -> obj.ReferenceEquals(o, null)) |> Array.map fst)

[<Test; SqlCheck.ExpectSql("LEFT OUTER JOIN|LEFT JOIN")>]
let ``groupJoin flattened with AsQueryable and DefaultIfEmpty is a left outer join``() =
    let dc = sql.GetDataContext()
    let res =
        query {
            for cust in dc.Main.Customers do
            groupJoin order in dc.Main.Orders on (cust.CustomerId = order.CustomerId) into result
            for order in result.AsQueryable().DefaultIfEmpty() do
            select (cust.CustomerId, order.OrderId)
        } |> Seq.toArray
    Assert.AreEqual(826, res.Length)

[<Test; SqlCheck.ExpectSql("WHERE", "LEFT OUTER JOIN|LEFT JOIN")>]
let ``groupJoin with DefaultIfEmpty and a where before the flattening``() =
    let dc = sql.GetDataContext()
    let res =
        query {
            for cust in dc.Main.Customers do
            groupJoin order in dc.Main.Orders on (cust.CustomerId = order.CustomerId) into result
            where (cust.CustomerId = "FISSA" || cust.CustomerId = "ALFKI")
            for order in result.DefaultIfEmpty() do
            select (cust.CustomerId, order.OrderId)
        } |> Seq.toArray
    Assert.AreEqual(6, res |> Array.filter (fun (c,_) -> c = "ALFKI") |> Array.length)
    Assert.AreEqual(1, res |> Array.filter (fun (c,_) -> c = "FISSA") |> Array.length)

[<Test; SqlCheck.ExpectSql("LEFT OUTER JOIN|LEFT JOIN")>]
let ``groupJoin with a composite key and DefaultIfEmpty``() =
    let dc = sql.GetDataContext()
    let viaGroupJoin =
        query {
            for cust in dc.Main.Customers do
            groupJoin order in dc.Main.Orders on ((cust.CustomerId, cust.City) = (order.CustomerId, order.ShipCity)) into result
            for order in result.DefaultIfEmpty() do
            select (cust.CustomerId, order.OrderId)
        } |> Seq.toArray
    let viaLeftOuterJoin =
        query {
            for cust in dc.Main.Customers do
            leftOuterJoin order in dc.Main.Orders on ((cust.CustomerId, cust.City) = (order.CustomerId, order.ShipCity)) into result
            for order in result.DefaultIfEmpty() do
            select (cust.CustomerId, order.OrderId)
        } |> Seq.toArray
    Assert.AreEqual(91, viaGroupJoin |> Array.distinctBy fst |> Array.length)
    CollectionAssert.AreEquivalent(viaLeftOuterJoin, viaGroupJoin)

[<Test; SqlCheck.ExpectSql("INNER JOIN", "LEFT OUTER JOIN|LEFT JOIN")>]
let ``groupJoin with DefaultIfEmpty after an inner join``() =
    // Only the join whose group has the DefaultIfEmpty is a left join.
    let dc = sql.GetDataContext()
    let viaJoin =
        query {
            for cust in dc.Main.Customers do
            join order in dc.Main.Orders on (cust.CustomerId = order.CustomerId)
            groupJoin emp in dc.Main.Employees on (order.EmployeeId = emp.EmployeeId) into emps
            for emp in emps.DefaultIfEmpty() do
            select (cust.CustomerId, order.OrderId, emp)
        } |> Seq.toArray
    let viaGroupJoin =
        query {
            for cust in dc.Main.Customers do
            groupJoin order in dc.Main.Orders on (cust.CustomerId = order.CustomerId) into ords
            for order in ords do
            groupJoin emp in dc.Main.Employees on (order.EmployeeId = emp.EmployeeId) into emps
            for emp in emps.DefaultIfEmpty() do
            select (cust.CustomerId, order.OrderId, emp)
        } |> Seq.toArray
    for res in [viaJoin; viaGroupJoin] do
        Assert.AreEqual(823, res.Length)
        Assert.AreEqual(72, res |> Array.filter (fun (_,_,e) -> obj.ReferenceEquals(e, null)) |> Array.length)

[<Test; SqlCheck.ExpectSql("LEFT OUTER JOIN|LEFT JOIN")>]
let ``groupJoin with DefaultIfEmpty chained over three tables``() =
    let dc = sql.GetDataContext()
    let res =
        query {
            for cust in dc.Main.Customers do
            groupJoin order in dc.Main.Orders on (cust.CustomerId = order.CustomerId) into ords
            for order in ords.DefaultIfEmpty() do
            groupJoin od in dc.Main.OrderDetails on (order.OrderId = od.OrderId) into dets
            for od in dets.DefaultIfEmpty() do
            select (cust.CustomerId, order.OrderId, od.ProductId)
        } |> Seq.toArray
    Assert.AreEqual(2142, res.Length)
    Assert.AreEqual(1, res |> Array.filter (fun (c,_,_) -> c = "FISSA") |> Array.length)
    Assert.AreEqual(12, res |> Array.filter (fun (c,_,_) -> c = "ALFKI") |> Array.length)

[<Test; SqlCheck.ExpectSql("LEFT OUTER JOIN|LEFT JOIN")>]
let ``a join after a flattened left join whose item has another name``() =
    // The joined table is `a` in the join and `order` in the for: the next join's key is of the same table.
    let dc = sql.GetDataContext()
    let viaGroupJoin =
        query {
            for cust in dc.Main.Customers do
            groupJoin a in dc.Main.Orders on (cust.CustomerId = a.CustomerId) into ords
            for order in ords.DefaultIfEmpty() do
            groupJoin b in dc.Main.OrderDetails on (order.OrderId = b.OrderId) into dets
            for od in dets.DefaultIfEmpty() do
            select (cust.CustomerId, order.OrderId, od.ProductId)
        } |> Seq.toArray
    let viaLeftOuterJoin =
        query {
            for cust in dc.Main.Customers do
            leftOuterJoin a in dc.Main.Orders on (cust.CustomerId = a.CustomerId) into ords
            for order in ords.DefaultIfEmpty() do
            leftOuterJoin b in dc.Main.OrderDetails on (order.OrderId = b.OrderId) into dets
            for od in dets.DefaultIfEmpty() do
            select (cust.CustomerId, order.OrderId, od.ProductId)
        } |> Seq.toArray
    Assert.AreEqual(2142, viaGroupJoin.Length)
    CollectionAssert.AreEquivalent(viaLeftOuterJoin, viaGroupJoin)

[<Test; SqlCheck.ExpectSql("[cust].[City] = [s].[City]")>]
let ``a join after a flattened group keyed on an earlier table``() =
    // The key of the join after the flattening is a column of the first table, not of the group's table.
    let dc = sql.GetDataContext()
    let viaLeftOuterJoin =
        query {
            for cust in dc.Main.Customers do
            leftOuterJoin order in dc.Main.Orders on (cust.CustomerId = order.CustomerId) into ords
            for order in ords.DefaultIfEmpty() do
            leftOuterJoin s in dc.Main.Suppliers on (cust.City = s.City) into sups
            for s in sups.DefaultIfEmpty() do
            select (cust.CustomerId, order.OrderId, s.SupplierId)
        } |> Seq.toArray
    Assert.AreEqual(826, viaLeftOuterJoin.Length)
    let viaGroupJoin =
        query {
            for cust in dc.Main.Customers do
            groupJoin order in dc.Main.Orders on (cust.CustomerId = order.CustomerId) into ords
            for order in ords.DefaultIfEmpty() do
            groupJoin s in dc.Main.Suppliers on (cust.City = s.City) into sups
            for s in sups.DefaultIfEmpty() do
            select (cust.CustomerId, order.OrderId, s.SupplierId)
        } |> Seq.toArray
    CollectionAssert.AreEquivalent(viaLeftOuterJoin, viaGroupJoin)
    let inner =
        query {
            for cust in dc.Main.Customers do
            groupJoin order in dc.Main.Orders on (cust.CustomerId = order.CustomerId) into ords
            for order in ords do
            join s in dc.Main.Suppliers on (cust.City = s.City)
            select (cust.CustomerId, order.OrderId, s.SupplierId)
        } |> Seq.toArray
    Assert.AreEqual(100, inner.Length)

[<Test; SqlCheck.ExpectSql("LEFT OUTER JOIN|LEFT JOIN")>]
let ``a composite key join after a flattened left join whose item has another name``() =
    let dc = sql.GetDataContext()
    let res =
        query {
            for cust in dc.Main.Customers do
            leftOuterJoin a in dc.Main.Orders on (cust.CustomerId = a.CustomerId) into ords
            for order in ords.DefaultIfEmpty() do
            leftOuterJoin b in dc.Main.Orders on ((order.OrderId, order.CustomerId) = (b.OrderId, b.CustomerId)) into same
            for again in same.DefaultIfEmpty() do
            select (cust.CustomerId, order.OrderId, again.OrderId)
        } |> Seq.toArray
    Assert.AreEqual(826, res.Length)
    Assert.IsTrue(res |> Array.forall (fun (_, o, o2) -> o = o2))

[<Test; SqlCheck.NoSql>]
let ``groupJoin on a filtered sub-query with DefaultIfEmpty fails loudly``() =
    // The sub-query's filter would be in the outer WHERE and drop the unmatched customers.
    let dc = sql.GetDataContext()
    let noCities : string[] = [||]
    let joinTo (orders: IQueryable<sql.dataContext.``main.OrdersEntity``>) =
        let ex =
            Assert.Catch(fun () ->
                query {
                    for cust in dc.Main.Customers do
                    groupJoin order in orders on (cust.CustomerId = order.CustomerId) into result
                    for order in result.DefaultIfEmpty() do
                    select (cust.CustomerId, order.OrderId)
                } |> Seq.toArray |> ignore)
        StringAssert.Contains("filtered sub-query", ex.Message)
    joinTo (query { for o in dc.Main.Orders do
                    where (o.ShipCity = "Berlin")
                    select o })
    joinTo (query { for o in dc.Main.Orders do
                    where (noCities.Contains o.ShipCity)
                    select o })

[<Test; SqlCheck.NoSql>]
let ``groupJoin with a group aggregate fails loudly``() =
    let dc = sql.GetDataContext()
    // Aggregating the join group can't be modelled as a flat join; it must fail with a clear
    // message instead of silently returning wrong results.
    let ex =
        Assert.Catch(fun () ->
            query {
                for cust in dc.Main.Customers do
                groupJoin order in dc.Main.Orders on (cust.CustomerId = order.CustomerId) into result
                select (cust.CustomerId, result.Count())
            } |> Seq.toArray |> ignore)
    StringAssert.Contains("groupJoin", ex.Message)

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple select two queries test``() =
    let dc = sql.GetDataContext SelectOperations.DatabaseSide
    // Works also with: let dc = sql.GetDataContext(SelectOperations.DotNetSide)
    let itm1 = 
        query {
            for cust in dc.Main.Customers do
            select cust
            head
        } 
    let itm2, isOk = 
        query {
            for o in dc.Main.Orders do
            where(o.CustomerId = itm1.CustomerId)
            select (o, (o.CustomerId = itm1.CustomerId))
            head
        } 
    Assert.AreEqual(itm1.CustomerId, itm2.CustomerId)
    Assert.IsTrue isOk

[<Test ; SqlCheck.ExpectSql("WHERE")>]
let ``option from simple select with exactly one``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where (cust.CustomerId = "ALFKI")
            select (Some cust)
            exactlyOneOrDefault
        } 

    match qry with
    | Some cust ->
        let pid = cust.CustomerId
        Assert.AreEqual("ALFKI",pid)
        let city = cust.City
        cust.City <- city + " upd "
        dc.SubmitUpdates()
        cust.City <- city
        dc.SubmitUpdates()
    | None ->
        Assert.Fail()
     

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple select with exactly one when not exists``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where (cust.CustomerId = "ZZZZ")
            select cust.CustomerId
            exactlyOneOrDefault
        }
    Assert.IsTrue(isNull qry)
    Assert.AreEqual(null, qry)  


[<Test ; SqlCheck.ExpectSql("WHERE")>]
let ``simple select with head``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where (cust.CustomerId = "ALFKI")
            select cust.CustomerId
            head
        }
    Assert.AreEqual("ALFKI", qry)  

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple select with head or Default``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where (cust.CustomerId = "ALFKI")
            select cust.CustomerId
            headOrDefault
        }
    Assert.AreEqual("ALFKI", qry)  

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple select with head or Default when not exists``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where (cust.CustomerId = "ZZZZ")
            select cust.CustomerId
            headOrDefault
        }
    Assert.AreEqual(null, qry)  

[<Test >]
let ``simple select query``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            select cust
        } |> Seq.toArray
    
    CollectionAssert.IsNotEmpty qry
    Assert.AreEqual("Obere Str. 57", qry.[0].Address)  

[<Test >]
let ``simple select query with different return types``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for ord in dc.Main.Orders do
            select (ord.Freight, ord.CustomerId, ord.OrderDate, ord.EmployeeId)
        } |> Seq.toArray
    
    CollectionAssert.IsNotEmpty qry


[<Test>]
let ``simplest select query into temp``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            select (cust.City, cust.Country) into y
            select (snd y, fst y)
        } |> Seq.toArray
    
    CollectionAssert.IsNotEmpty qry
    Assert.AreEqual("Germany", fst qry.[0])

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simplest select into where``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            select (cust.City + "te") into y
            select (y+"st") into y2
            where (y2 <> "Helsinktest")
        } |> Seq.toArray
    
    CollectionAssert.IsNotEmpty qry
    CollectionAssert.Contains(qry, "Aachentest")

[<Test>]
let ``simplest select query let temp``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            let y = cust.City
            select cust.Address
        } |> Seq.toArray
    
    CollectionAssert.IsNotEmpty qry
    CollectionAssert.Contains(qry, "Obere Str. 57")

[<Test>]
let ``simple select query let temp nested``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            let y1 = cust.Address
            let y2 = cust.City
            select (y1, y2)
        } |> Seq.toArray
    
    CollectionAssert.IsNotEmpty qry
    Assert.AreEqual("Obere Str. 57", fst qry.[0])

[<Test>]
let ``simple select query let temp``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            let y = cust.City + "test"
            select y
        } |> Seq.toArray
    
    CollectionAssert.IsNotEmpty qry
    CollectionAssert.Contains(qry, "Berlintest")
    
    //Assert.AreEqual("Aachentest", qry.[0])
    //Assert.AreEqual("Berlintest", qry.[0])


[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple select query let where``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            let y = cust.City + "test"
            where (cust.Address <> "")
            select y
        } |> Seq.toArray
    
    CollectionAssert.IsNotEmpty qry
    CollectionAssert.Contains(qry, "Berlintest")

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple select query let temp used in where``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            let y = cust.City + "test"
            where (y <> "")
            select y
        } |> Seq.toArray
    
    CollectionAssert.IsNotEmpty qry
    CollectionAssert.Contains(qry, "Berlintest")

[<Test>]
let ``simple select query let temp used in select database``() = 
    let dc = sql.GetDataContext SelectOperations.DatabaseSide
    let qry = 
        query {
            for cust in dc.Main.Customers do
            let t1 = cust.City + "te"
            select (t1 + "st", cust.PostalCode)
        } |> Seq.toArray
    
    CollectionAssert.IsNotEmpty qry
    Assert.AreEqual("Berlintest", fst qry.[0])

[<Test >]
let ``simple select query with operations in select``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            select (cust.Country + " " + cust.Address + (1).ToString())
        } |> Seq.toArray
    
    CollectionAssert.IsNotEmpty qry
    CollectionAssert.Contains(qry, "Germany Berliner Platz 431")

[<Test ; SqlCheck.ExpectSql("WHERE")>]
let ``simple select where query``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where (cust.CustomerId = "ALFKI")
            select cust
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry
    Assert.AreEqual(1, qry.Length)
    Assert.AreEqual("Berlin", qry.[0].City)


[<Test ; SqlCheck.ExpectSql("WHERE")>]
let ``simple select where null query``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where (cust.CustomerId <> null)
            select cust
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry
    Assert.AreEqual(91, qry.Length)
    Assert.AreEqual("Berlin", qry.[0].City)


[<Test ; SqlCheck.ExpectSql("WHERE")>]
let ``simple select where query right side``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where ("ALFKI" = cust.CustomerId)
            select cust
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry
    Assert.AreEqual(1, qry.Length)
    Assert.AreEqual("Berlin", qry.[0].City)

[<Test ; SqlCheck.ExpectSql("WHERE")>]
let ``simple select where query between col properties``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for order in dc.Main.Orders do
            where (order.ShippedDate > order.RequiredDate)
            select (order.ShippedDate, order.RequiredDate)
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry
    Assert.AreEqual(37, qry.Length)

[<Test >]
let ``simple nth query``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            select cust
            nth 4
        }
    Assert.AreEqual("London", qry.City)


[<Test ; SqlCheck.ExpectSql("WHERE")>]
let ``simple select where not query``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where (cust.CustomerId <> "ALFKI")
            select cust
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry
    Assert.AreEqual(90, qry.Length)

[<Test ; SqlCheck.ExpectSql("WHERE")>]
let ``simple select where in query``() =
    let dc = sql.GetDataContext()
    let arr = ["ALFKI"; "ANATR"; "AROUT"]
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where (arr.Contains cust.CustomerId)
            select cust.CustomerId
        } |> Seq.toArray
    let res = query

    CollectionAssert.IsNotEmpty qry
    Assert.AreEqual(3, qry.Length)
    Assert.IsTrue(qry.Contains "ANATR")

[<Test ; SqlCheck.ExpectSql("WHERE")>]
let ``simple select where in set query``() =
    let dc = sql.GetDataContext()
    let itmSet = ["ALFKI"; "ANATR"; "AROUT"] |> Set.ofList
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where (itmSet.Contains cust.CustomerId)
            select cust.CustomerId
        } |> Seq.toArray
    let res = query

    CollectionAssert.IsNotEmpty qry
    Assert.AreEqual(3, qry.Length)
    Assert.IsTrue(qry.Contains "ANATR")

    
[<Test ; SqlCheck.ExpectSql("WHERE")>]
let ``simple select where not-in query``() =
    let dc = sql.GetDataContext()
    let arr = ["ALFKI"; "ANATR"; "AROUT"]
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where (not(arr.Contains cust.CustomerId))
            select cust.CustomerId
        } |> Seq.toArray
    let res = query

    CollectionAssert.IsNotEmpty qry
    Assert.AreEqual(88, qry.Length)
    Assert.IsFalse(qry.Contains "ANATR")

[<Test ; SqlCheck.ExpectSql("WHERE")>]
let ``simple select where in queryable query``() =

    let dc = sql.GetDataContext()
    let query1 = 
        query {
            for cust in dc.Main.Customers do
            where (cust.City="London")
            select cust.CustomerId
        }

    let query2 = 
        query {
            for cust in dc.Main.Customers do
            where (query1.Contains cust.CustomerId)
            select cust.CustomerId
        } |> Seq.toArray
    let res = query

    CollectionAssert.IsNotEmpty query2
    Assert.AreEqual(6, query2.Length)
    Assert.IsTrue(query2.Contains "EASTC")

[<Test ; SqlCheck.ExpectSql("WHERE", "LEFT OUTER JOIN|LEFT JOIN")>]
let ``simple select where inner-join box-check and not in queryable query``() =

    let dc = sql.GetDataContext()
    let query1 = 
        query {
            for cust in dc.Main.Customers do
            where (cust.City="London")
            select cust.CustomerId
        }

    let query2 = 
        query {
            for cust in dc.Main.Customers do
            for ord in (!!) cust.``main.Orders by CustomerID`` do
            where (box ord.OrderDate = null &&
               not(query1.Contains cust.CustomerId))
            select cust.CustomerId
        } |> Seq.toArray
    let res = query

    CollectionAssert.IsNotEmpty query2
    Assert.AreEqual(3, query2.Length)
    CollectionAssert.Contains(query2, "FISSA")

[<Test ; SqlCheck.ExpectSql("WHERE", "IN(")>]
let ``simple select where in query custom syntax``() =
    let dc = sql.GetDataContext()
    let arr = ["ALFKI"; "ANATR"; "AROUT"]
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where (cust.CustomerId |=| arr)
            select cust.CustomerId
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry
    Assert.AreEqual(3, qry.Length)
    Assert.IsTrue(qry.Contains "ANATR")

[<Test ; SqlCheck.ExpectSql("WHERE")>]
let ``simple select where like query``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where (cust.CustomerId.Contains "a")
            select cust.CustomerId
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry
    CollectionAssert.Contains(qry, "FRANR")

[<Test ; SqlCheck.ExpectSql("WHERE")>]
let ``simple select where like query2``() =
    let dc = sql.GetDataContext()

    let x = {| Test = "a" |}
    let itm1 = 
        query {
            for cust in dc.Main.Customers do
            where (cust.CustomerId.Contains x.Test && cust.CustomerId > (string x.Test) )
            select cust
        } |> Seq.head

    let qry = 
        query {
            for cust in dc.Main.Customers do
            where (cust.CustomerId.Contains itm1.CustomerId && int cust.CustomerId >= int itm1.CustomerId)
            select cust.CustomerId
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry
    CollectionAssert.Contains(qry, "ALFKI")


[<Test ; SqlCheck.ExpectSql("WHERE")>]
let ``simple select where query with operations in where``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where (cust.CustomerId = "ALFKI" && (cust.City.StartsWith "B"))
            select cust
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry
    Assert.AreEqual(1, qry.Length)
    Assert.AreEqual("Berlin", qry.[0].City)

[<Test; SqlCheck.ExpectSql("MIN(")>]
let ``simple select query with minBy``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for ord in dc.Main.OrderDetails do
            minBy (decimal ord.Discount)
        }   
    Assert.AreEqual(0m, qry)

[<Test; SqlCheck.ExpectSql("MIN(")>]
let ``simple select query with minBy2``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for ord in dc.Main.OrderDetails do
            minBy ord.Discount
        }   
    Assert.AreEqual(0., qry)


[<Test; SqlCheck.ExpectSql("MIN(")>]
let ``simple select query with minBy DateTime``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for emp in dc.Main.Employees do
            minBy emp.BirthDate
        }   
    Assert.AreEqual(DateTime(1937, 09, 19), qry)

[<Test; SqlCheck.ExpectSql("SUM(")>]
let ``simple select query with sumBy``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for od in dc.Main.OrderDetails do
            sumBy od.UnitPrice
        }
    Assert.Greater(56501m, qry)
    Assert.Less(56499m, qry)

[<Test; Ignore("Not supported, but you can do this via: query { ... select od.UnitPrice } |> Seq.sumAsync or |> Seq.sumQuery")>]
let ``simple select query with sumBy join``() = 
    let dc = sql.GetDataContext()

    let qry = 
        query {
            for od in dc.Main.OrderDetails do
            join o in dc.Main.Orders on (od.OrderId=o.OrderId)
            sumBy od.UnitPrice
        }

    Assert.Greater(56501m, qry)
    Assert.Less(56499m, qry)

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``subquery with 1 tables``() = 
    let dc = sql.GetDataContext()

    let qry = 
        query {
            for od in dc.Main.OrderDetails do
            where (od.UnitPrice <> 0m)
        }

    let qry2 =
        qry.Select(fun od -> od.UnitPrice)
    let qry2 = qry2 |> Seq.toList

    Assert.IsNotEmpty(qry2)


[<Test; Ignore("Not supported")>]
let ``subquery with 2 tables``() = 
    let dc = sql.GetDataContext()

    let qry = 
        query {
            for od in dc.Main.OrderDetails do
            join o in dc.Main.Orders on (od.OrderId=o.OrderId)
            where (od.UnitPrice <> 0m)
        }

    let qry2 =
        qry.Select(fun (od, o) -> od.UnitPrice)
    let qry2 = qry2 |> Seq.toList

    Assert.IsNotEmpty(qry2)

[<Test; SqlCheck.ExpectSql("WHERE", "ORDER BY", "JOIN")>]
let ``simple where before join test``() = 
    let dc = sql.GetDataContext()

    let qry = 
        query {
            for od in dc.Main.OrderDetails do
            where(od.OrderId > 0L)
            join o in dc.Main.Orders on (od.OrderId=o.OrderId)
            sortBy od.OrderId
            select (od.OrderId, o.OrderId)
        } |> Seq.toArray

    Assert.AreEqual(qry.Length, 2155)
    Assert.LessOrEqual((fst qry.[0]), (fst qry.[1000]))
    CollectionAssert.Contains(qry, (10257L, 10257L))

[<Test; SqlCheck.ExpectSql("WHERE", "ORDER BY")>]
let ``simple where before join test2``() = 
    let dc = sql.GetDataContext()

    let qry = 
        query {
            for od in dc.Main.OrderDetails do
            where(od.UnitPrice > 100m)
            for ord in od.``main.Orders by OrderID`` do
            sortBy ord.ShipCity
            select ord
        } |> Seq.toArray

    Assert.AreEqual(qry.Length, 46)
    Assert.LessOrEqual(qry.[0].ShipCity, qry.[40].ShipCity)


[<Test>]
let ``simple navigation sum async``() = 
    task {
        let dc = sql.GetDataContext()

        let qry = 
            query {
                for od in dc.Main.OrderDetails do
                for ord in od.``main.Orders by OrderID`` do
                select ord.Freight
            } |> Seq.sumAsync

        let! res = 
            qry

        Assert.GreaterOrEqual(res, 0m)
    } :> Task

[<Test; SqlCheck.ExpectSql("WHERE", "ORDER BY")>]
let ``simple where before join test3``() = 
    let dc = sql.GetDataContext()

    let qry = 
        query {
            for od in dc.Main.OrderDetails do
            for prod in od.``main.Products by ProductID`` do
            where(od.UnitPrice > 100m && prod.Discontinued = false)
            for ord in od.``main.Orders by OrderID`` do
            for cust in ord.``main.Customers by CustomerID`` do
            where (cust.CustomerId <> "ALFKI")
            sortBy ord.ShipCity
            select ord
        } |> Seq.toArray

    Assert.AreEqual(qry.Length, 24)
    Assert.LessOrEqual(qry.[0].ShipCity, qry.[20].ShipCity)

[<Test; SqlCheck.ExpectSql("SUM(")>]
let ``simple select query with sumBy times two``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for od in dc.Main.OrderDetails do
            sumBy (od.UnitPrice*od.UnitPrice-2m)
        }
    Assert.Greater(3393420m, qry)
    Assert.Less(3393418m, qry)


[<Test; SqlCheck.ExpectSql("AVG(")>]
let ``simple select query with averageBy``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for od in dc.Main.OrderDetails do
            averageBy od.UnitPrice
        }
    Assert.Greater(27m, qry)
    Assert.Less(26m, qry)

[<Test; SqlCheck.ExpectSql("AVG(")>]
let ``simple select query with averageBy length``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for c in dc.Main.Customers do
            averageBy (decimal c.ContactName.Length)
        }
    Assert.Greater(14m, qry)
    Assert.Less(13m, qry)


[<Test; SqlCheck.ExpectSql("GROUP BY")>]
let ``simplest select query with groupBy``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            groupBy cust.City
        } |> Seq.toArray

    Assert.IsNotEmpty(qry)

[<Test; SqlCheck.ExpectSql("GROUP BY")>]
let ``simplest select query with groupBy 2 columns``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            groupBy (cust.City, cust.Address)
        } |> Seq.toArray

    Assert.IsNotEmpty(qry)

[<Test; SqlCheck.ExpectSql("GROUP BY")>]
let ``simplest select query with groupBy key aggregate``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            groupBy (cust.City+"1") into g
            select g.Key
        } |> Seq.toArray

    Assert.IsNotEmpty(qry)


[<Test; SqlCheck.ExpectSql("GROUP BY")>]
let ``simplest select query with groupBy aggregate``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for o in dc.Main.Orders do
            groupBy o.OrderDate.Date into g
            select (g.Key, g.Sum(fun p -> if p.Freight > 1m then p.Freight else 0m))
        } |> Seq.toArray

    Assert.IsNotEmpty(qry)

[<Test; SqlCheck.ExpectSql("GROUP BY")>]
let ``simplest select query with groupBy aggregate via select``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for o in dc.Main.Orders do
            groupBy o.OrderDate.Date into g
            select (g.Key, g.Select(fun p -> if p.Freight > 1m then p.Freight else 0m).Sum())
        } |> Seq.toArray

    Assert.IsNotEmpty(qry)

[<Test; SqlCheck.ExpectSql("GROUP BY", "SUM(")>]
let ``simplest select query with groupBy aggregate temp total``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for o in dc.Main.Orders do
            groupBy o.OrderDate.Date into g
            let total = query {
                for s in g do
                sumBy s.Freight
            }
            select (g.Key, total)
        } |> Seq.toArray

    Assert.IsNotEmpty(qry)

[<Test>]
let ``simplest select query with groupBy constant``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for p in dc.Main.Products do
            groupBy 1 into g
            select (g.Max(fun p -> p.CategoryId), g.Average(fun p -> p.CategoryId))
        } |> Seq.head

    Assert.AreEqual(fst(qry), 8)
    Assert.Greater(fst(qry), snd(qry))

[<Test>]
let ``simplest select query with groupBy constant with operation``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for p in dc.Main.Products do
            groupBy 1 into g
            select (g.Max(fun p -> p.CategoryId+p.CategoryId+p.CategoryId))
        } |> Seq.head

    Assert.AreEqual(qry, 24)

[<Test; SqlCheck.ExpectSql("JOIN")>]
let ``simple select query with join groupBy constant``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for o in dc.Main.Orders do
            join od in dc.Main.OrderDetails on (o.OrderId = od.OrderId)
            groupBy 1 into g
            select (g.Max(fun (_,od) -> od.Discount), g.Average(fun (o,_) -> o.Freight),
                    g.Max(fun (o,od) -> (decimal od.Discount) + o.Freight + 1m),
                    g.Sum(fun (o,od)-> (if o.OrderDate < DateTime.Now then 0.0 else (float od.Discount))
                   )
            )
        } |> Seq.toArray

    Assert.IsNotEmpty(qry)

[<Test; SqlCheck.ExpectSql("GROUP BY")>]
let ``simple select query with groupBy``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            groupBy cust.City into c
            select (c.Key, c.Count())
        }
    let res = qry |> dict  
    Assert.IsNotEmpty(res)
    Assert.AreEqual(6, res.["London"])

[<Test; SqlCheck.ExpectSql("WHERE|HAVING", "ORDER BY", "GROUP BY")>]
let ``simple select query with groupBy and then sort``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for order in dc.Main.Orders do
            groupBy order.ShipCity into ts
            where (ts.Count() > 1)
            sortBy ts.Key
            thenBy ts.Key
            select (ts.Key, ts.Average(fun o -> o.Freight))
        }
    let res = qry |> dict  
    Assert.IsNotEmpty(res)
    let lonAvg = res.["London"]
    Assert.Less(50, lonAvg)
    Assert.Greater(100, lonAvg)

[<Test; SqlCheck.ExpectSql("GROUP BY")>]
let ``simple select query with groupBy multiple columns``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for p in dc.Main.Products do
            groupBy (p.ReorderLevel, p.CategoryId) into c
            select (c.Key, c.Sum(fun i -> i.UnitPrice))
        }
    let res = qry |> dict  
    Assert.IsNotEmpty(res)

[<Test; SqlCheck.ExpectSql("GROUP BY")>]
let ``simple select query with groupBy sum``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for od in dc.Main.OrderDetails do
            groupBy od.ProductId into p
            select (
                p.Key,
                p.Sum(fun f -> f.UnitPrice),
                p.Sum(fun f -> f.Discount),
                p.Sum(fun f -> f.UnitPrice+1m),
                p.Sum(fun f -> f.UnitPrice+2m)
                )
        } |> Seq.toList

    let mapped = qry |> List.map(fun (k,v1,v2,v3,v4) -> k, (v1,v2,v3,v4)) |> Map.ofList
    let fstUnitPrice, fstDiscount, plusones, plustwos = mapped.[1L]
    Assert.Greater(652m, fstUnitPrice)
    Assert.Less(651m, fstUnitPrice)
    Assert.Greater(2.96m, fstDiscount)
    Assert.Less(2.95m, fstDiscount)
    Assert.Greater(699m, plusones)
    Assert.Less(689m, plusones)
    Assert.Greater(plustwos, plusones)
        
[<Test; SqlCheck.ExpectSql("WHERE|HAVING", "GROUP BY")>]
let ``simple select query with groupBy having count``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            groupBy cust.City into c
            where (c.Count() > 1)
            where (c.Count() < 6)
            select (c.Key, c.Count())
        }
    let res = qry |> dict  
    Assert.IsNotEmpty(res)
    Assert.AreEqual(3, res.["Buenos Aires"])

[<Test; SqlCheck.ExpectSql("WHERE|HAVING", "GROUP BY")>]
let ``simple select query with groupBy where and having``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for emp in dc.Main.Employees do
            where (emp.Country = "USA")
            groupBy emp.City into grp
            where (grp.Count() > 0)
            select (grp.Key, grp.Sum(fun e -> e.EmployeeId))
        }
    let res = qry |> dict
    Assert.IsFalse(res.ContainsKey "London")
    Assert.IsNotEmpty(res)
    Assert.AreEqual(4, res |> Seq.length)
    Assert.AreEqual(9L, res.["Seattle"])


[<Test; SqlCheck.ExpectSql("WHERE|HAVING", "GROUP BY")>]
let ``simple select query with groupBy having key``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            groupBy cust.City into c
            where (c.Key = "London") 
            select (c.Key, c.Count()) 
        } |> Seq.toList
    let res = qry |> dict  
    Assert.IsNotEmpty(res)
    Assert.AreEqual(6, res.["London"])

[<Test; SqlCheck.ExpectSql("WHERE|HAVING", "GROUP BY")>]
let ``simple select query with groupBy having nested``() = 
    let dc = sql.GetDataContext()
    let subQry = 
        query {
            for cust in dc.Main.Customers do
            groupBy cust.City into c
            where (c.Key = "London") 
            select c.Key 
        }
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where (subQry.Contains cust.City)
            select cust.CustomerId 
        } |> Seq.toArray

    Assert.IsNotEmpty(qry)
    Assert.Contains("AROUT", qry)

[<Test; SqlCheck.ExpectSql("GROUP BY")>]
let ``simple select query with groupBy date``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for emp in dc.Main.Employees do
            groupBy emp.BirthDate into e
            select (e.Key, e.Count())
        }
    let res = qry |> dict  
    Assert.IsNotEmpty(res)

[<Test; SqlCheck.ExpectSql("WHERE|HAVING", "GROUP BY")>]
let ``simple select query with groupBy2``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where (cust.City = "London")
            groupBy (cust.Country, cust.City) into c
            select (c.Key, c.Count()+1)
        } |> dict  
    Assert.IsNotNull(qry)
    Assert.AreEqual(7, qry.Sum(fun k -> k.Value))

[<Test; SqlCheck.ExpectSql("WHERE|HAVING", "GROUP BY")>]
let ``simple select query with groupBy complex operations``() = 
    let dc = sql.GetDataContext SelectOperations.DatabaseSide
    let old = DateTime(1990,01,01)
    let qry = 
        query {
            for o in dc.Main.Orders do
            where (o.OrderDate > old)
            groupBy (o.ShipCountry, o.ShipCity) into c
            select (
                c.Key,
                c.Sum(fun (ord) -> if ord.ShipCity = "London" then ord.Freight+1m else ord.Freight))
        } |> dict
    Assert.IsNotNull(qry)
    Assert.AreEqual(458.91m, qry.["Belgium", "Bruxelles"])
    Assert.AreEqual(2151.67m, qry.["UK", "London"])

[<Test; SqlCheck.ExpectSql("WHERE|HAVING", "GROUP BY", "JOIN")>]
let ``simple select query with groupBy join complex operations``() = 
    let dc = sql.GetDataContext()
    let old = DateTime(1990,01,01)
    let qry = 
        query {
            for o in dc.Main.Orders do
            join od in dc.Main.OrderDetails on (o.OrderId = od.OrderId)
            where (o.OrderDate > old)
            groupBy (o.ShipCountry, o.ShipCity) into c
            select (
                c.Key,
                c.Sum(fun (ord,od) -> if ord.ShipCity = "London" then ord.Freight+1m else ord.Freight))
        } |> Seq.toArray
    Assert.IsNotNull(qry)

[<Test; SqlCheck.ExpectSql("GROUP BY")>]
let ``simple groupValBy item``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            groupValBy cust.ContactTitle cust.City 
        } |> Seq.toList
    Assert.IsNotEmpty(qry)

[<Test; SqlCheck.ExpectSql("GROUP BY")>]
let ``simple select query with groupValBy``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            groupValBy cust.ContactTitle cust.City into g
            select (g.Key, g.Count())
        } |> dict  
    Assert.IsNotEmpty(qry)

[<Test; SqlCheck.ExpectSql("GROUP BY")>]
let ``complex select query with groupValBy``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            groupValBy (cust.ContactTitle, Int32.Parse(cust.PostalCode)) (cust.PostalCode, cust.City) into g
            let maxPlusOne = 1 + query {for i in g do sumBy (snd i) }
            select (snd(g.Key), maxPlusOne)
        } |> dict  
    Assert.IsNotEmpty(qry)

[<Test>]
let ``simple if query``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            if cust.Country = "UK" then select cust.City
        } |> Seq.toArray
    CollectionAssert.IsNotEmpty qry
    CollectionAssert.Contains(qry, "London")
    CollectionAssert.DoesNotContain(qry, "Helsinki")

[<Test>]
let ``simple select query with case``() = 
    // SELECT CASE WHEN ([cust].[Country] = @param1) THEN [cust].[City] ELSE @param2 END as [result] FROM main.Customers as [cust]
    let dc = sql.GetDataContext SelectOperations.DatabaseSide
    let qry = 
        query {
            for cust in dc.Main.Customers do
            select (if cust.Country = "UK" then (cust.City)
                else ("Outside UK"))
        } |> Seq.toArray
    CollectionAssert.IsNotEmpty qry
    CollectionAssert.Contains(qry, "London")
    CollectionAssert.Contains(qry, "Outside UK")

[<Test>]
let ``simple select query with case on client``() = 
    // SELECT [Customers].[Country] as 'Country',[Customers].[City] as 'City' FROM main.Customers as [Customers]
    let dc = sql.GetDataContext SelectOperations.DotNetSide
    let qry = 
        query {
            for cust in dc.Main.Customers do
            select (if cust.Country = "UK" then (cust.City)
                else ("Outside UK"))
        } |> Seq.toArray
    CollectionAssert.IsNotEmpty qry
    CollectionAssert.Contains(qry, "London")
    CollectionAssert.Contains(qry, "Outside UK")

[<Test; SqlCheck.ExpectSql("ORDER BY")>]
let ``simple select and sort query``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            sortBy cust.City
            select cust.City
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry    
    CollectionAssert.AreEquivalent([|"Aachen"; "Albuquerque"; "Anchorage"|], qry.[0..2])

[<Test; SqlCheck.ExpectSql("ORDER BY")>]
let ``simple select and sort query2``() =
    let dc = sql.GetDataContext()
    let sortbyCity=true
    let qry = 
        query {
            for cust in dc.Main.Customers do
            sortBy (if sortbyCity then "1" else cust.Address)
            thenBy cust.City
            select cust.City
        }
    let qry = qry |> Seq.toArray

    CollectionAssert.IsNotEmpty qry    
    CollectionAssert.AreEquivalent([|"Aachen"; "Albuquerque"; "Anchorage"|], qry.[0..2])

[<RequireQualifiedAccess>]
type SortbyCity =
    | A
    | B
    | Asdf

    override this.ToString() =
        match this with
        | SortbyCity.A -> "a"
        | SortbyCity.B -> "b"
        | SortbyCity.Asdf -> "asdf"

[<Test; SqlCheck.ExpectSql("ORDER BY")>]
let ``simple select and sort query3``() =
    let dc = sql.GetDataContext()
    let sortbyCity=SortbyCity.Asdf
    let qry = 
        query {
            for cust in dc.Main.Customers do
            sortBy (
                match sortbyCity with
                | SortbyCity.A
                | SortbyCity.B -> (string) cust.Address
                | SortbyCity.Asdf -> (string) cust.City)
            select cust.City
        }
    let qry = qry |> Seq.toArray

    CollectionAssert.IsNotEmpty qry    
    CollectionAssert.AreEquivalent([|"Aachen"; "Albuquerque"; "Anchorage"|], qry.[0..2])


[<Test; SqlCheck.ExpectSql("ORDER BY")>]
let ``simple select and sort desc query``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            sortByDescending cust.City
            select cust.City
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry    
    CollectionAssert.AreEquivalent([|"Århus"; "Warszawa"; "Walla Walla"|], qry.[0..2])

[<Test; SqlCheck.ExpectSql("ORDER BY")>]
let ``simple select and sort query with then by query``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            sortBy cust.Country
            thenBy cust.City
            select cust.City
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry    
    CollectionAssert.AreEquivalent([|"Buenos Aires"; "Buenos Aires"; "Buenos Aires"; "Graz"|], qry.[0..3])

[<Test; SqlCheck.ExpectSql("ORDER BY")>]
let ``simple select and sort query with then by desc query``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            sortBy cust.Country
            thenByDescending cust.City
            select cust.City
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry    
    CollectionAssert.AreEquivalent([|"Buenos Aires"; "Buenos Aires"; "Buenos Aires"; "Salzburg"|], qry.[0..3])

[<Test; SqlCheck.ExpectSql("ORDER BY", "LIMIT 1|TOP 1|FETCH NEXT 1")>]
let ``simple sort query with lambda cast to IComparable``() =
    let dc = sql.GetDataContext()
    let qry =
        query {
            for cust in dc.Main.Customers do
            sortBy ((fun (c : sql.dataContext.``main.CustomersEntity``) -> c.CustomerId :> IComparable) cust)
            select cust.City
            take 1
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry
    CollectionAssert.AreEquivalent([|"Berlin"|], qry)

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple date opearations with implicit convert``() = 
    let dc = sql.GetDataContext()
    let today = DateTime.Today
    let qry = 
        query {
            for emp in dc.Main.Employees do
            where (emp.BirthDate.AddHours 5 < today)
            select (emp.BirthDate.AddDays 5)
        } |> Seq.toList
    CollectionAssert.IsNotEmpty qry

[<Test; SqlCheck.ExpectSql("ORDER BY", "LIMIT 1|TOP 1|FETCH NEXT 1")>]
let ``simple sort query with then by desc query with lambda cast to IComparable``() =
    let dc = sql.GetDataContext()
    let qry =
        query {
            for cust in dc.Main.Customers do
            sortBy cust.CompanyName
            thenByDescending ((fun (c : sql.dataContext.``main.CustomersEntity``) -> c.CustomerId :> IComparable) cust)
            select cust.City
            take 1
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry
    CollectionAssert.AreEquivalent([|"Berlin"|], qry)

[<Test; SqlCheck.ExpectSql("JOIN")>]
let ``simple select query with join``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            join order in dc.Main.Orders on (cust.CustomerId = order.CustomerId)
            select (cust.CustomerId, order.OrderDate)
        } |> Seq.toArray
    
    CollectionAssert.IsNotEmpty qry
    CollectionAssert.AreEquivalent(
        [|
            "VINET", DateTime(1996,7,4)
            "TOMSP", DateTime(1996,7,5)
            "HANAR", DateTime(1996,7,8)
            "VICTE", DateTime(1996,7,8)
        |], qry.[0..3])


[<Test; SqlCheck.ExpectSql("WHERE|HAVING", "GROUP BY", "JOIN")>]
let ``simple select query with join and then groupBy``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
                for cust in dc.Main.Customers do
                join order in dc.Main.Orders on (cust.CustomerId = order.CustomerId)
                where(cust.Address <> "Road" && order.ShipName <> "mcboatface")
                groupBy (cust.City, order.ShipCity) into g
                select (g.Key, g.Max(fun (c,o) -> c.PostalCode))
            } 
    let res = qry |> dict  
    Assert.IsNotEmpty(res)
    Assert.AreEqual("WX3 6FW", res.["London","London"])

[<Test; SqlCheck.ExpectSql("WHERE|HAVING", "GROUP BY", "JOIN")>]
let ``simple select query with join and then groupBy 2``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
                for cust in dc.Main.Customers do
                join order in dc.Main.Orders on (cust.CustomerId = order.CustomerId)
                join order2 in dc.Main.Orders on (order.OrderId = order2.OrderId)
                where(order2.ShipCity = "London")
                groupBy (order.ShipName, order.ShipCity, order2.ShipCity, order.ShipCountry, order2.ShippedDate) into g
                select (g.Key, g.Max(fun (c,o1,o2) -> c.PostalCode))
            }
    let res = qry |> Seq.toList  
    Assert.IsNotEmpty(res)
    Assert.AreEqual(32, res.Length)

[<Test; SqlCheck.ExpectSql("GROUP BY", "JOIN")>]
let ``simple select query with joins and then groupBy``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
                for cust in dc.Main.Customers do
                join order in dc.Main.Orders on (cust.CustomerId = order.CustomerId)
                join order2 in dc.Main.Orders on (cust.CustomerId = order2.CustomerId)
                groupBy (cust.City, order.ShipCity) into g
                select (g.Key, g.Max(fun (c,o,o2) -> c.PostalCode))
            }
    let res = qry |> dict  
    Assert.IsNotEmpty(res)
    Assert.AreEqual("WX3 6FW", res.["London","London"])

[<Test; Ignore("Grouping over 4 tables is not supported yet")>]
let ``simple select query with many joins and then groupBy``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
                for cust in dc.Main.Customers do
                join order in dc.Main.Orders on (cust.CustomerId = order.CustomerId)
                join order2 in dc.Main.Orders on (cust.CustomerId = order2.CustomerId)
                join order3 in dc.Main.Orders on (cust.CustomerId = order3.CustomerId)
                groupBy (cust.City, order.ShipCity) into g
                select (g.Key, g.Max(fun (c,o,o2,o3) -> c.PostalCode))
            }
    let res = qry |> dict  
    Assert.IsNotEmpty(res)
    Assert.AreEqual("WX3 6FW", res.["London","London"])

[<Test; Ignore("Joining over grouping is not supported yet")>]
let ``simple select query with groupBy and then join``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            groupBy cust.City into c
            join order in dc.Main.Orders on (c.Key = order.ShipCity)
            select (c.Key, c.Count(), order.ShipCity)
        }
    let res = qry |> Seq.toList  
    Assert.IsNotEmpty(res)

[<Test; SqlCheck.ExpectSql("JOIN")>]
let ``simple select query with join multi columns``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            join order in dc.Main.Orders on ((cust.CustomerId, cust.CustomerId) = (order.CustomerId, order.CustomerId))
            select (cust.CustomerId, order.OrderDate)
        } |> Seq.toArray
    
    CollectionAssert.IsNotEmpty qry
    CollectionAssert.AreEquivalent(
        [|
            "VINET", DateTime(1996,7,4)
            "TOMSP", DateTime(1996,7,5)
            "HANAR", DateTime(1996,7,8)
            "VICTE", DateTime(1996,7,8)
        |], qry.[0..3])


[<Test>]
let ``simple select query with join using relationships``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            for order in cust.``main.Orders by CustomerID`` do
            select (cust.CustomerId, order.OrderDate)
        } |> Seq.toArray
    
    CollectionAssert.IsNotEmpty qry
    CollectionAssert.AreEquivalent(
        [|
            "VINET", DateTime(1996,7,4)
            "TOMSP", DateTime(1996,7,5)
            "HANAR", DateTime(1996,7,8)
            "VICTE", DateTime(1996,7,8)
        |], qry.[0..3])

[<Test; SqlCheck.ExpectSql("JOIN")>]
let ``simple select query with group join``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            groupJoin ord in dc.Main.Orders on (cust.CustomerId = ord.CustomerId) into g
            for order in g do
            join orderDetail in dc.Main.OrderDetails on (order.OrderId = orderDetail.OrderId)
            select (cust.CustomerId, orderDetail.ProductId, orderDetail.Quantity)
        } |> Seq.toArray
    
    CollectionAssert.IsNotEmpty qry
    CollectionAssert.AreEquivalent(
        [|
            "VINET", 11L, 12
            "VINET", 42L, 10
            "VINET", 72L, 5
            "TOMSP", 14L, 9
            "TOMSP", 51L, 40
            "HANAR", 41L, 10
            "HANAR", 51L, 35
            "HANAR", 65L, 15
        |], qry.[0..7])

[<Test>]
let ``simple select query with multiple joins on relationships``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            for order in cust.``main.Orders by CustomerID`` do
            for orderDetail in order.``main.OrderDetails by OrderID`` do
            select (cust.CustomerId, orderDetail.ProductId, orderDetail.Quantity)
        } |> Seq.toArray
    
    CollectionAssert.IsNotEmpty qry
    CollectionAssert.AreEquivalent(
        [|
            "VINET", 11L, 12s
            "VINET", 42L, 10s
            "VINET", 72L, 5s
            "TOMSP", 14L, 9s
            "TOMSP", 51L, 40s
            "HANAR", 41L, 10s
            "HANAR", 51L, 35s
            "HANAR", 65L, 15s
        |], qry.[0..7])

[<Test; SqlCheck.ExpectSql("LEFT OUTER JOIN|LEFT JOIN")>]
let ``simple select query with left outer join``() =
    let dc = sql.GetDataContext()
    let qry =
        query {
            for cust in dc.Main.Customers do
            leftOuterJoin order in dc.Main.Orders on (cust.CustomerId = order.CustomerId) into result
            for order in result.DefaultIfEmpty() do
            select (cust.CustomerId, order.OrderDate)
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry
    // One row per order, plus one row for each customer that has no orders (left-join semantics).
    Assert.AreEqual(826, qry.Length)
    // Matched rows carry the real order date (order-independent membership checks).
    CollectionAssert.Contains(qry, ("VINET", DateTime(1996,7,4)))
    CollectionAssert.Contains(qry, ("TOMSP", DateTime(1996,7,5)))
    // A customer with no orders still appears, with a defaulted (no-match) order date.
    let fissa = qry |> Array.filter (fun (c,_) -> c = "FISSA")
    Assert.AreEqual(1, fissa.Length)
    Assert.AreEqual(Unchecked.defaultof<DateTime>, snd fissa.[0])

[<Test; SqlCheck.ExpectSql("SUM(")>]
let ``simple sumBy``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for od in dc.Main.OrderDetails do
            sumBy od.UnitPrice
        }
    Assert.That(qry, Is.EqualTo(56500.91M).Within(0.001M))

[<Test>]
let ``simple async sum``() = 
    task {
        let dc = sql.GetDataContext()
        let! qry = 
            query {
                 for od in dc.Main.OrderDetails do
                 select od.UnitPrice
             } |> Seq.sumAsync
        Assert.That(qry, Is.EqualTo(56500.91M).Within(0.001M))
    } :> Task

[<Test>]
let ``simple async sum with operations``() = 
    task {
        let dc = sql.GetDataContext()
        let! qry = 
            query {
                 for od in dc.Main.OrderDetails do
                 select ((od.UnitPrice+1m)*od.UnitPrice)
             } |> Seq.sumAsync
        Assert.That(qry, Is.EqualTo(3454230.7769M).Within(0.1M))
    } :> Task

[<Test; SqlCheck.ExpectSql("JOIN")>]
let ``simple async sum with join and operations``() = 
    task {
        let dc = sql.GetDataContext()
        let! qry = 
            query {
                 for od in dc.Main.OrderDetails do
                 join o in dc.Main.Orders on (od.OrderId = o.OrderId)
                 select ((od.UnitPrice+1m)*od.UnitPrice)
             } |> Seq.sumAsync

        Assert.That(qry, Is.EqualTo(3454230.7769M).Within(0.1M))

        let! qry2 = 
            query {
                 for o in dc.Main.Orders do
                 join od in dc.Main.OrderDetails on (o.OrderId = od.OrderId)
                 select ((od.UnitPrice+1m)*od.UnitPrice)
             } |> Seq.sumAsync

        Assert.That(qry2, Is.EqualTo(3454230.7769M).Within(0.1M))
    } :> Task

[<Test>]
let ``simple async sum with operations 2``() = 
    task {
        let dc = sql.GetDataContext()
        let! qry = 
            query {
                 for emp in dc.Main.Employees do
                 select (decimal emp.HireDate.Year*2m*Math.Min(
                             2m, if emp.HireDate.Subtract(emp.BirthDate.AddYears 1).Days>0 then
                                     Math.Abs(
                                         decimal(emp.HireDate.Subtract(emp.BirthDate).Days)/decimal(emp.HireDate.Subtract(emp.BirthDate.AddYears 1).Days))
                                 else 1m
                         ))
             } |> Seq.sumAsync
        Assert.That(qry, Is.EqualTo(31886.0M).Within(1.0M))
    } :> Task

[<Test; SqlCheck.ExpectSql("WHERE")>]
// Note: 
// Use float if you try to do any math, don't use decimal.
// Decimal is by intention of SQL-drivers handled as text to be non-lossy,
// but that's why you cant do math on SQLite decimals.
let ``simple math op``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for od in dc.Main.OrderDetails do
            where ((float od.UnitPrice) * (float od.Quantity) > 100.)
            select (od.OrderId, (float od.UnitPrice) * (float od.Quantity) > 100.)
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry

[<Test; SqlCheck.ExpectSql("AVG(")>]
let ``simple averageBy``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for od in dc.Main.OrderDetails do
            averageBy od.UnitPrice
        }
    Assert.That(qry, Is.EqualTo(26.2185m).Within(0.001M))

[<Test>]
let ``simple averageByNullable``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for od in dc.Main.OrderDetails do
            averageByNullable (Nullable(od.UnitPrice))
        }
    Assert.That(qry, Is.EqualTo(26.2185m).Within(0.001M))

[<Test ; SqlCheck.ExpectSql("DISTINCT")>]
let ``simple select with distinct``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            select cust.City
            distinct
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry   
    Assert.AreEqual(69, qry.Length) 
    CollectionAssert.AreEquivalent([|"Aachen"; "Albuquerque"; "Anchorage"|], qry.[0..2])

[<Test; SqlCheck.ExpectSql("OFFSET 5")>]
let ``simple select with skip``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            select cust.City
            skip 5
        } 
        |> Seq.toArray

    CollectionAssert.IsNotEmpty qry   
    Assert.AreEqual(86, qry.Length) 
    CollectionAssert.AreEquivalent([|"Bergamo"; "Berlin"; "Bern"|], qry.[0..2])

[<Test ; SqlCheck.ExpectSql("LIMIT 5|TOP 5|FETCH NEXT 5")>]
let ``simple select with take``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            select cust.City
            take 5
        } 
        |> Seq.toArray

    CollectionAssert.IsNotEmpty qry   
    Assert.AreEqual(5, qry.Length) 
    CollectionAssert.AreEquivalent([|"Aachen"; "Albuquerque"; "Anchorage"; "Barcelona"; "Barquisimeto"|], qry)  

[<Test>]
let ``simple select query with all``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for ord in dc.Main.OrderDetails do
            all (ord.UnitPrice > 0m)
        }   
    Assert.IsTrue(qry)

[<Test>]
let ``simple select query with all false``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for ord in dc.Main.OrderDetails do
            all (ord.UnitPrice > 10m)
        }   
    Assert.IsFalse(qry)

[<Test>]
let ``simple select query with find``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for ord in dc.Main.OrderDetails do
            find (ord.UnitPrice > 10m)
        }   
    Assert.AreEqual(14m, qry.UnitPrice)

type Simple = {First : string}

type Dummy<'t> = D of 't

[<Test >]
let ``simple select into a generic type`` () =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for emp in dc.Main.Customers do
            select (D {First=emp.ContactName})
        } |> Seq.toList

    CollectionAssert.IsNotEmpty qry

[<Test >]
let ``simple select into a generic type with pipe`` () =
    if isMono then 
        Console.WriteLine "This is not supported in Mono: simple select into a generic type with pipe"
        Assert.IsFalse false
    else
        let dc = sql.GetDataContext()
        let qry = 
            query {
                for emp in dc.Main.Customers do
                select ({First=emp.ContactName} |> D)
            } |> Seq.toList

        CollectionAssert.IsNotEmpty qry

[<Test ; SqlCheck.ExpectSql("WHERE")>]
let ``simple select with bool outside query``() = 
    let dc = sql.GetDataContext()
    let rnd = Random()
    // Direct booleans outside LINQ:
    let myCond1 = true
    let myCond2 = false
    let myCond3 = rnd.NextDouble() > 0.5
    let myCond4 = 4

    let qry = 
        query {
            for cust in dc.Main.Customers do
            // Simple booleans outside queries are supported:
            where (((myCond1) && cust.City="Helsinki" || myCond1) || cust.City="London")
            // Boolean in select fetches just either country or address, not both:
            select (if not myCond3 then cust.Country else cust.Address)
        } |> Seq.toArray
    
    CollectionAssert.IsNotEmpty qry


[<Test ; SqlCheck.ExpectSql("WHERE")>]
let ``simple select with bool outside query2``() = 
    let dc = sql.GetDataContext()
    let rnd = Random()
    // Direct booleans outside LINQ:
    let myCond1 = true
    let myCond2 = false
    let myCond3 = rnd.NextDouble() > 0.5
    let myCond4 = 4

    let qry = 
        query {
            for cust in dc.Main.Customers do
            // Simple booleans outside queries are supported:
            where (myCond4 > 3 || (myCond2 && cust.Address="test" && not myCond2))
            // Boolean in select fetches just either country or address, not both:
            select (if myCond4 <> 8 then cust.Country else cust.Address)
        } |> Seq.toArray
    
    CollectionAssert.IsNotEmpty qry

[<Test ; SqlCheck.ExpectSql("LIMIT 3|TOP 3|FETCH NEXT 3")>]
let ``simple select cross-join test``() = 
    //crossjoin: SELECT ... FROM Customers, Employees
    let dc = sql.GetDataContext()
    let qry = 
        query { 
            for cust in dc.Main.Customers do
            for emp in dc.Main.Employees do
            select (cust.ContactName, emp.LastName)
            take 3
        } |> Seq.toList
    Assert.IsNotNull(qry)
    CollectionAssert.Contains(qry, ("Maria Anders", "Buchanan"))


[<Test ; SqlCheck.ExpectSql("WHERE", "LIMIT 3|TOP 3|FETCH NEXT 3")>]
let ``simple select cross-join test 3 tables``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query { 
            for cust in dc.Main.Customers do
            for emp in dc.Main.Employees do
            for ter in dc.Main.Territories do
            where (cust.City=emp.City && ter.RegionId > 3L)
            select (cust.ContactName, emp.LastName, ter.RegionId)
            take 3
        } |> Seq.toList
    Assert.IsNotNull(qry) 
    CollectionAssert.Contains(qry, ("Karl Jablonski", "Davolio", 4L))

[<Test >]
let ``simple select join and cross-join test``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query { 
            for cust in dc.Main.Customers do
            for x in cust.``main.Orders by CustomerID`` do
            for emp in dc.Main.Employees do
            select (x.Freight, cust.ContactName, emp.LastName)
            head
        } 
    Assert.IsNotNull(qry) 

[<Test>]
let ``simple select nested query``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for c3 in (query {
                for b2 in (query {
                    for a1 in (query {
                        for emp in dc.Main.Employees do
                        select emp
                    }) do
                    select a1
                }) do
                select b2.LastName
            }) do
            select c3
        } |> Seq.toList
    Assert.IsNotNull(qry)    
    CollectionAssert.Contains(qry, "Fuller")

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple select nested emp query``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            for a1 in (query {
                for emp in dc.Main.Employees do
                select emp
            }) do
            where(a1.FirstName = cust.ContactName || a1.City = cust.City)
            select a1.FirstName
        } |> Seq.toList
    Assert.IsNotNull(qry)    
    CollectionAssert.Contains(qry, "Anne")

[<Test ; SqlCheck.ExpectSql("WHERE")>]
let ``simple select entityValue form another query``() = 
    let dc = sql.GetDataContext()
    let ent1 = 
        query {
            for cust in dc.Main.Customers do
            select cust
        } |> Seq.head

    let ent2 = 
        query {
            for c in dc.Main.Customers do
            where (c.CustomerId = ent1.CustomerId)
            select c
        } |> Seq.head

    Assert.IsNotNull(ent2)    
    Assert.AreEqual(ent1.CustomerId, ent2.CustomerId)    

[<Test; SqlCheck.ExpectSql("ORDER BY")>]
let ``simple select nested query sort``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for emp2 in (query {
                for ter in dc.Main.EmployeesTerritories do
                for emp in ter.``main.Employees by EmployeeID`` do
                select emp
            }) do
            sortBy emp2.EmployeeId
            select emp2.Address
        } |> Seq.toList
    Assert.IsNotNull(qry)

[<Test; SqlCheck.ExpectSql("WHERE", "JOIN")>]
let ``simple select join twice to same table``() = 
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for emp in dc.Main.Employees do
            join cust1 in dc.Main.Customers on (emp.Country = cust1.Country)
            join cust2 in dc.Main.Customers on (emp.Country = cust2.Country)
            where (cust1.City = "Butte" && cust2.City = "Kirkland")
            select (emp.EmployeeId, cust1.City, cust2.City)
        } |> Seq.toList
    Assert.AreEqual(5,qry.Length)    
    let _,c1,c2 = qry.[0]
    Assert.AreEqual("Butte",c1)    
    Assert.AreEqual("Kirkland",c2)    

[<Test; SqlCheck.ExpectSql("WHERE", "JOIN")>]
let ``simple select with multiple table joins with 4 tables``() =
    let dc = sql.GetDataContext()
    let results =
        query {
            for customer in dc.Main.Customers do
            join order in dc.Main.Orders on (customer.CustomerId = order.CustomerId)
            join orderDetail in dc.Main.OrderDetails on (order.OrderId = orderDetail.OrderId)
            join product in dc.Main.Products on (orderDetail.ProductId = product.ProductId)
            where (customer.Country = "USA")
            select (customer.ContactName, product.ProductName)
        } |> Seq.toArray
    Assert.IsTrue(results.Length >= 0)

[<Test >]
let ``simple select query async``() = 
    task {
        let dc = sql.GetDataContext() 
        let task = 
            task {
                let! asyncquery =
                    query {
                        for cust in dc.Main.Customers do
                        select cust
                    } |> Seq.executeQueryAsync 
                return asyncquery |> Seq.toList
            }
        do! (task :> Task)
        CollectionAssert.IsNotEmpty task.Result
    } :> Task

[<Test ; SqlCheck.ExpectSql("WHERE")>]
let ``simple select query async2``() = 
    task {
        let dc = sql.GetDataContext() 
        let! res = 
            task {
                 let! asyncquery =
                     query {
                         for cust in dc.Main.Customers do
                         where (cust.City <> "")
                         select (cust.Address, cust.City, cust.ContactName)
                     } |> Seq.executeQueryAsync 
                 return asyncquery
             }
        CollectionAssert.IsNotEmpty res
        let r = res |> Seq.toArray
        CollectionAssert.Contains(r, ("55 Grizzly Peak Rd.", "Butte", "Liu Wong"))
    } :> Task

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple select query async3``() =
    task {
        let dc = sql.GetDataContext() 
        let! res = 
            task {
                 let asyncquery =
                     query {
                         for cust in dc.Main.Customers do
                         where (cust.City <> "")
                     }
                 // Let's mix some good old LINQ. (Not recommended!) Note: the query above didn't have Select, it's returning cust.
                 let res = asyncquery.Where(fun cust -> cust.City = "London").Select(fun cust -> (cust.Address, cust.City, cust.ContactName)).Distinct()
                 let! d = res |> Seq.lengthAsync
                 return d
             }
        Assert.IsTrue(res > 0)
        ()
    } :> Task

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple select query async4``() =
    task {
        let dc = sql.GetDataContext() 
        let! res = 
            task {
                 let asyncquery =
                     query {
                         for cust in dc.Main.Customers do
                         where (cust.City <> "")
                         select cust
                     }

                 let! res = asyncquery |> Seq.headAsync
                 return res
             }
        Assert.IsNotNull(res)
        ()
    } :> Task


[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple select query async5``() =
    task {
        let dc = sql.GetDataContext()
        let! _ = async {
                     let! city, country = 
                         task {
                             let asyncquery =
                                 query {
                                     for cust in dc.Main.Customers do
                                     where (cust.City <> "")
                                     select (cust.City, cust.Country)
                                 }

                             let! res = asyncquery |> Seq.headAsync
                             return res
                         } |> Async.AwaitTask
                     Assert.IsNotNull(city)
                     Assert.IsNotNull(country)
                  } |> Async.StartImmediateAsTask
        ()
    } :> Task

type CustomType = {
    Location : String;
    Country : String;
}

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple select query async6``() =
    task {
        let dc = sql.GetDataContext()
        let! _ = async {
                     let! customRec = 
                         task {
                             let asyncquery =
                                 query {
                                     for cust in dc.Main.Customers do
                                     where (cust.City <> "")
                                     select { Location = cust.City; Country = cust.Country }
                                 }

                             let! res = asyncquery |> Seq.headAsync
                             return res
                         } |> Async.AwaitTask
                     Assert.IsNotNull(customRec)
                     Assert.IsNotNull(customRec.Location)
                  } |> Async.StartImmediateAsTask
        ()
    } :> Task

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple select query lengthAsync``() =
    task {
        let dc = sql.GetDataContext()
        let! count =
            query {
                for customer in dc.Main.Customers do
                where (customer.Country = "USA")
                select customer.CustomerId
            } |> Seq.lengthAsync
        Assert.IsTrue(count >= 0)
    }

[<Test ; SqlCheck.ExpectSql("WHERE", "DISTINCT")>] // Generates COUNT(DISTINCT CustomerId)
let ``simple select with distinct count async``() =
    task {
        let! _ = async {
                     let dc = sql.GetDataContext()
                     let! res =
                         task {
                             let qry = 
                                 query {
                                     for cust in dc.Main.Customers do
                                     where (cust.City <> "Helsinki")
                                     distinct
                                     select(cust.City, cust.CustomerId)
                                 }
                             let! leng = qry |> Seq.lengthAsync
                             return leng
                         } |> Async.AwaitTask
                     Assert.AreEqual(90, res)
                  } |> Async.StartImmediateAsTask
        ()
    } :> Task


type sqlOption = SqlDataProvider<Common.DatabaseProviderTypes.SQLITE, connectionString, CaseSensitivityChange=Common.CaseSensitivityChange.ORIGINAL, UseOptionTypes=FSharp.Data.Sql.Common.NullableColumnType.OPTION, ResolutionPath = resolutionPath, SQLiteLibrary=sqliteLib>

[<Test>]
let ``simple select query with different return types options``() = 
    let dc = sqlOption.GetDataContext()
    let qry = 
        query {
            for ord in dc.Main.Orders do
            select (ord.Freight, ord.CustomerId, ord.OrderDate, ord.EmployeeId, ord.OrderId, ord.ShipCity.IsSome)
        } |> Seq.toArray
    
    CollectionAssert.IsNotEmpty qry

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple select with contains query with where boolean option type``() =
    let dc = sqlOption.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where cust.City.IsSome
            select cust.CustomerId
            contains "ALFKI"
        }
    Assert.IsTrue(qry)

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple select with contains query with where not boolean option type``() =
    let dc = sqlOption.GetDataContext()
    let qry =
        query {
            for cust in dc.Main.Customers do
            where (not cust.City.IsNone)
            select cust.CustomerId
            contains "ALFKI"
        }
    Assert.IsTrue(qry)

[<Test; SqlCheck.ExpectSql("LEFT OUTER JOIN|LEFT JOIN")>]
let ``leftOuterJoin with option types yields None for unmatched columns``() =
    // Issue #540: with UseOptionTypes, the left-joined columns must be None when there is no match.
    let dc = sqlOption.GetDataContext()
    let res =
        query {
            for cust in dc.Main.Customers do
            leftOuterJoin order in dc.Main.Orders on (cust.CustomerId = order.CustomerId.Value) into result
            for order in result.DefaultIfEmpty() do
            select (cust.CustomerId, order.OrderDate)
        } |> Seq.toArray
    // matched customer: the option column has a value
    let alfki = res |> Array.filter (fun (c,_) -> c = "ALFKI")
    Assert.AreEqual(6, alfki.Length)
    Assert.IsTrue(alfki |> Array.forall (fun (_,d) -> Option.isSome d))
    // unmatched customer (no orders): the option column is None
    let fissa = res |> Array.filter (fun (c,_) -> c = "FISSA")
    Assert.AreEqual(1, fissa.Length)
    Assert.AreEqual(None, snd fissa.[0])

[<Test; SqlCheck.ExpectSql("WHERE", "LEFT OUTER JOIN|LEFT JOIN")>]
let ``groupJoin with DefaultIfEmpty and option types``() =
    let dc = sqlOption.GetDataContext()
    let res =
        query {
            for cust in dc.Main.Customers do
            groupJoin order in dc.Main.Orders on (cust.CustomerId = order.CustomerId.Value) into result
            for order in result.DefaultIfEmpty() do
            where order.CustomerId.IsNone
            select (cust.CustomerId, order.OrderDate)
        } |> Seq.toArray
    CollectionAssert.AreEquivalent([|"FISSA", None; "PARIS", None; "WOLZA", None|], res)

[<Test; SqlCheck.ExpectSql("WHERE", "LEFT OUTER JOIN|LEFT JOIN")>]
let ``leftOuterJoin anti-join finds customers without orders``() =
    // The classic anti-join: LEFT JOIN + IS NULL on the joined side. The where on the
    // left-joined column must translate to `IS NULL` and keep only the unmatched rows.
    let dc = sqlOption.GetDataContext()
    let res =
        query {
            for cust in dc.Main.Customers do
            leftOuterJoin order in dc.Main.Orders on (cust.CustomerId = order.CustomerId.Value) into result
            for order in result.DefaultIfEmpty() do
            where order.CustomerId.IsNone
            select cust.CustomerId
        } |> Seq.toArray
    CollectionAssert.AreEquivalent([|"FISSA"; "PARIS"; "WOLZA"|], res)

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple select with where boolean option types``() =
    let dc = sqlOption.GetDataContext()
    let getOptionFilter (city : string option) = 
        query {
            for c in dc.Main.Customers do
            where (c.City = city)
            select c.CustomerId
        } |> Seq.toList

    let nullCase = getOptionFilter None //[City] IS NULL
    let someCase = getOptionFilter (Some "London") //[City] = @param1

    Assert.IsEmpty nullCase
    Assert.IsNotEmpty someCase

type MyOpt = {MyItem: string option}

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple select with custom option types in where``() =
    let dc = sqlOption.GetDataContext()
    let someItem = {MyItem = Some "London"}
    let noneItem = {MyItem = None}
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where (cust.City = someItem.MyItem && (cust.City <> noneItem.MyItem))
            select cust.CustomerId
            headOrDefault
        }
    Assert.AreEqual("AROUT",qry)    

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple async sum with option operations``() = 
    task {
        let dc = sqlOption.GetDataContext()
        let! qry = 
            query {
                 for od in dc.Main.OrderDetails do
                 where (od.UnitPrice>0m)
                 select ((od.UnitPrice)*(decimal)od.OrderId)
             } |> Seq.sumAsync
        Assert.That(qry, Is.EqualTo(603221955M).Within(10M))
    } :> Task

[<Test ; SqlCheck.ExpectSql("JOIN", "LEFT OUTER JOIN|LEFT JOIN")>]
let ``simple select query with left join``() = 
    let dc = sqlOption.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            join order in (!!) dc.Main.Orders on (cust.CustomerId = order.OrderId.ToString())
            select (cust.CustomerId, order.OrderDate)
        } |> Seq.toArray
    
    CollectionAssert.IsNotEmpty qry
    Assert.AreEqual(91, qry.Length)

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple math operations query``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for p in dc.Main.Products do
            where (p.ProductId - 21L = 23L)
            select p.ProductId
        } |> Seq.toList

    Assert.AreEqual(44L, qry.Head)

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple math operations query2``() =
    let dc = sql.GetDataContext()
    let qry2 = 
        query {
            for p in dc.Main.Products do
            where (p.UnitPrice <> 30m && ((p.UnitPrice - 30m) = (30m - p.UnitPrice)))
            select p.UnitPrice
        } |> Seq.toList
    CollectionAssert.IsEmpty qry2

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple canonical operation substing query``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            // Database spesific warning here: Substring of SQLite starts from 1.
            where (cust.CustomerId.Substring(2,3)+"F"="NATF")
            select cust.CustomerId
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry
    Assert.AreEqual(1, qry.Length)
    Assert.IsTrue(qry.Contains "ANATR")

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple canonical operation inverted operations query``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for o in dc.Main.Orders do
            where (500m < o.Freight)
            select o.OrderId
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry
    Assert.AreEqual(13, qry.Length)
    CollectionAssert.Contains(qry, 10514L)

[<Test; SqlCheck.ExpectSql("WHERE", "ORDER BY", "JOIN", "DISTINCT")>]
let ``simple canonical operations query``() =
    let dc = sql.GetDataContext()

    let qry = 
        let L = "L"
        query {
            // Silly query not hitting indexes, so testing purposes only...
            for cust in dc.Main.Customers do
            join emp in dc.Main.Employees on (cust.City.Trim() + "x" + cust.Country = emp.City.Trim() + "x" + emp.Country)
            join secondCust in dc.Main.Customers on (cust.City + emp.City + "A" = secondCust.City + secondCust.City + "A")
            where (
                cust.City + emp.City + cust.City + emp.City + cust.City = cust.City + emp.City + cust.City + emp.City + cust.City
                && abs emp.EmployeeId+1L > 4L 
                && cust.City.Length + secondCust.City.Length + emp.City.Length = 3 * cust.City.Length
                && (cust.City.Replace("on","xx") + L).Replace("xx","on") + ("O" + L) = "London" + "LOL" 
                && cust.City.IndexOf("n")>0 && cust.City.IndexOf(cust.City.Substring(1,cust.City.Length-1))>0
                && Math.Max(emp.BirthDate.Date.AddYears(3).Month + 1, 0) > 3
                && emp.BirthDate.AddDays(1.).Subtract(emp.BirthDate).Days=1
            )
            sortBy (abs(abs(emp.BirthDate.Day * emp.BirthDate.Day)))
            select (cust.CustomerId, cust.City, emp.BirthDate)
            distinct
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry
    Assert.AreEqual(12, qry.Length)
    Assert.IsTrue(qry.[0] |> fun (id,c,b) -> c="London" && b.Month>2)

[<Test; SqlCheck.ExpectSql("WHERE", "JOIN", "DISTINCT")>]
let ``simple canonical operations case-when-elses``() =
    let dc = sql.GetDataContext()

    let qry1 = 
        query {
            for cust in dc.Main.Customers do
            join emp in dc.Main.Employees on (cust.City.Trim() + "_" + cust.Country = emp.City.Trim() + "_" + emp.Country)
            where ((if box emp.BirthDate=null then 200 else 100) = 100) 
            where ((if emp.EmployeeId > 1L then 200 else 100) = 100) 
            where ((if emp.BirthDate > emp.BirthDate then 200 else 100) = 100)
            select (cust.CustomerId, cust.City, emp.BirthDate)
            distinct
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry1

    let qry2 = 
        query {
            for cust in dc.Main.Customers do
            where ((if cust.City=cust.ContactName then cust.City else cust.Address)<>"x") 
            where ( (if cust.City.Substring(0,3)<>"Lond" then cust.City else cust.Address) = "London")
            select cust.City
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry2
    CollectionAssert.Contains(qry2, "London")

[<Test ; SqlCheck.ExpectSql("JOIN", "DISTINCT")>]
let ``simple operations in select query``() =
    let dc = sql.GetDataContext()
    //let dc = sql.GetDataContext(SelectOperations.DatabaseSide) // same results, maybe different order

    let qry = 
        let L = "L"
        query {
            for cust in dc.Main.Customers do
            join emp in dc.Main.Employees on (cust.City + "_" + cust.Country = emp.City + "_" + emp.Country)
            join secondCust in dc.Main.Customers on (cust.City = secondCust.City)
            select (
                cust.City + emp.City + cust.City + emp.City + cust.City = cust.City + emp.City + cust.City + emp.City + cust.City
                && abs emp.EmployeeId+1L > 4L 
                && cust.City.Length + secondCust.City.Length + emp.City.Length = 3 * cust.City.Length
                && (cust.City.Replace("on","xx") + L).Replace("xx","on") + ("O" + L) = "London" + "LOL" 
                && cust.City.IndexOf("n")>0 && cust.City.IndexOf(cust.City.Substring(1,cust.City.Length-1))>0
                && Math.Max(emp.BirthDate.Date.AddYears(3).Month + 1, 0) > 3
            )
            distinct
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry
    Assert.AreEqual(6, qry.Length)

[<Test; SqlCheck.ExpectSql("WHERE", "JOIN", "DISTINCT")>]
let ``simple canonical operations in nested select query``() =
    let dc = sql.GetDataContext()

    let qry1 = 
        let L = "L"
        query {
            for cust in dc.Main.Customers do
            join emp in dc.Main.Employees on (cust.City + "_" + cust.Country = emp.City + "_" + emp.Country)
            join secondCust in dc.Main.Customers on (cust.City = secondCust.City)
            select (cust.City.Replace("on","xx") + secondCust.City.Length.ToString())
            distinct
        } 
    let qry2 = 
        query {
            for cust in dc.Main.Customers do
            where (qry1.Contains(cust.City.Replace("on","xx") + "6"))
            select cust
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry2
    Assert.AreEqual(6, qry2.Length)

[<Test; SqlCheck.ExpectSql("ORDER BY", "JOIN")>]
let ``simple canonical join query``() =
    let dc = sql.GetDataContext()

    let qry1 = 
        query {
            for cust in dc.Main.Customers do
            join emp in dc.Main.Employees on (cust.City = if emp.City = "" then "" else emp.City)
            sortBy cust.ContactName
            select cust.ContactName
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry1
    CollectionAssert.Contains(qry1, "Simon Crowther")
    Assert.LessOrEqual(qry1.[0], qry1.[10])

    let qry2 = 
        query {
            for emp in dc.Main.Employees do
            join cust in dc.Main.Customers on ((if emp.City = "" then "" else emp.City) = cust.City)
            sortBy cust.ContactName
            select cust.ContactName
        } |> Seq.toArray

    CollectionAssert.IsNotEmpty qry2
    CollectionAssert.AreEqual(qry1, qry2)

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple query yield test``() = 
    let dc = sql.GetDataContext()
    let query1 = 
        query {
            for cus in dc.Main.Customers do
            where (cus.City = "London")
            yield (cus.City + "1")
        }

    let res = query1 |> Seq.toList
    CollectionAssert.IsNotEmpty res
    CollectionAssert.Contains(query1, "London1")

[<Test; SqlCheck.ExpectSql("WHERE", "UNION", "INTERSECT", "EXCEPT")>]
let ``simple union query test``() = 
    let dc = sql.GetDataContext()
    let query1 = 
        query {
            for cus in dc.Main.Customers do
            where (cus.City <> "Atlantis1")
            select cus.City
        }
    let query2 = 
        query {
            for emp in dc.Main.Employees do
            where (emp.City <> "Atlantis2")
            select emp.City
        } 

    // Union: query1 contains 69 distinct values, query2 distinct 5 and res1 is 71 distinct values
    let res1 = query1.Union(query2) |> Seq.toArray
    Assert.IsNotEmpty(res1)
    CollectionAssert.Contains(res1, "Portland")
    // Intersect contains 3 values:
    let res2 = query1.Intersect(query2) |> Seq.toArray
    Assert.IsNotEmpty(res2)
    CollectionAssert.Contains(res2, "Seattle")
    // Except contains 2 values:
    let res3 = query2.Except(query1) |> Seq.toArray
    Assert.IsNotEmpty(res3)
    CollectionAssert.Contains(res3, "Redmond")
    

[<Test>]
let ``simple union all query test``() = 
    let dc = sql.GetDataContext()
    let query1 = 
        query {
            for cus in dc.Main.Customers do
            select cus.City
        }
    let query2 = 
        query {
            for emp in dc.Main.Employees do
            select emp.City
        } 

    // Union all:
    // query1 contains 91 values and query2 contains 8 so res2 contains 99 values.
    let res2 = query1.Concat(query2) |> Seq.toArray
    Assert.IsNotEmpty(res2)
    CollectionAssert.Contains(res2, "Sevilla")
    
[<Test; SqlCheck.ExpectSql("GROUP BY")>]
let ``verify groupBy results``() = 
    let dc = sql.GetDataContext()
    let enumtest =
        query {
            for cust in dc.Main.Customers do
            select cust
        } |> Seq.toList
    let inlogics = 
        query {
            for cust in enumtest do
            groupBy cust.City into c
            select (c.Key, c.Count())
        } |> Seq.toArray |> Array.sortBy fst

    let groupqry = 
        query {
            for cust in dc.Main.Customers do
            groupBy cust.City into c
            select (c.Key, c.Count())
        } |> Seq.toArray |> Array.sortBy fst
    let res = groupqry |> dict  

    CollectionAssert.AreEqual(inlogics,groupqry)

[<Test ; SqlCheck.ExpectSql("WHERE")>]
let ``simple delete where query``() =
    task {
        let dc = sql.GetDataContext()
        let! _ = query {
                     for cust in dc.Main.Customers do
                     where (cust.City = "Atlantis" || cust.CompanyName = "Home")
                 } |> Seq.``delete all items from single table``
        ()
    } :> Task

[<Test; SqlCheck.ExpectSql("LEFT OUTER JOIN|LEFT JOIN")>]
let ``simple left join``() = 
    let dc = sqlOption.GetDataContext()
    let qry = 
        query {
            for o in dc.Main.Orders do
            for c in (!!) o.``main.Customers by CustomerID`` do
            select (o.CustomerId, c.CustomerId)
        } |> Seq.toArray
    
    let hasNulls = Seq.exists Option.isNone (qry |> Seq.map fst)
    Assert.IsTrue hasNulls


[<Test>]
let ``simple query sproc result``() = 
    task {
        let dc = sql.GetDataContext()
        let pragmaSchemav = dc.Pragma.Get.Invoke "schema_version"
        let res = pragmaSchemav.ResultSet |> Array.map(fun i -> i.ColumnValues |> Map.ofSeq)
        let ver = (res |> Array.head).["schema_version"] :?> Int64
        Assert.IsTrue(ver > 1L)

        let pragmaFk = dc.Pragma.GetOf.Invoke("foreign_key_list", "EmployeesTerritories")
        let res = pragmaFk.ResultSet |> Array.map(fun i -> i.ColumnValues |> Map.ofSeq)
        Assert.IsNotNull(res)

        let! pragmaSchemaAsync = 
            dc.Pragma.Get.InvokeAsync "schema_version"
        Assert.IsNotNull(pragmaSchemaAsync.ResultSet)
    } :> Task

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple select with subquery exists subquery``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where(query {
                    for cust2 in dc.Main.Customers do
                    exists(cust2.CustomerId = "ALFKI")
                })
            select cust.CustomerId
        } |> Seq.toList
    Assert.IsNotEmpty(qry)
    Assert.AreEqual(91, qry.Count())
    CollectionAssert.Contains(qry, "QUEEN")

[<Test; SqlCheck.ExpectSql("JOIN")>]
let ``simple select with join subqry``() =
    let dc = sql.GetDataContext()
    let subqry =
        query {
            for cust2 in dc.Main.Customers do
            select cust2
        }
    let qry =
        query {
            for cust in dc.Main.Customers do
            join cust2 in subqry on (cust.CustomerId = cust2.CustomerId)
            select (cust.CustomerId, cust2.City)
        } |> Seq.toList
    Assert.IsNotEmpty(qry)
    Assert.AreEqual(91, qry.Count())
    CollectionAssert.Contains(qry |> List.map fst, "QUEEN")

[<Test; SqlCheck.ExpectSql("WHERE", "JOIN")>]
let ``simple select with join to filtered subqry``() =
    let dc = sql.GetDataContext()
    let expected =
        query {
            for c in dc.Main.Customers do
            where (c.City = "London")
            select c.CustomerId
        } |> Seq.toList |> List.sort
    let subqry =
        query {
            for cust2 in dc.Main.Customers do
            where (cust2.City = "London")
            select cust2
        }
    let qry =
        query {
            for cust in dc.Main.Customers do
            join londonCust in subqry on (cust.CustomerId = londonCust.CustomerId)
            select cust.CustomerId
        } |> Seq.toList |> List.sort
    Assert.AreEqual(expected, qry)

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple select with subquery exists parameter from main query``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for o in dc.Main.Orders do
            where(query {
                    for od in dc.Main.OrderDetails do
                    where (od.Quantity > (int16 10))
                    exists(od.OrderId = o.OrderId)
                })
            select o.OrderId
        } |> Seq.toList
    Assert.IsNotEmpty(qry)
    Assert.AreEqual(718, qry.Count())
    CollectionAssert.Contains(qry, 10305L)

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple select with subquery not exists parameter from main query``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for o in dc.Main.Orders do
            where(not(query {
                    for od in dc.Main.OrderDetails do
                    where (od.Quantity < (int16 10))
                    exists(od.OrderId = o.OrderId)
                }))
            select o.OrderId
        } |> Seq.toList
    Assert.IsNotEmpty(qry)
    Assert.AreEqual(506, qry.Count())
    CollectionAssert.Contains(qry, 10372L)

[<Test; Ignore("Not supported: FSharp.Core's query translator compiles the inner query before the provider sees it, and fails on the outer ('free') variable o. Write the correlation with exists instead.")>]
let ``simple select with subquery in parameter from main query``() =
    let dc = sql.GetDataContext()
    let qry = 
        query {
            for o in dc.Main.Orders do
            where( o.OrderId |=| query {
                    for od in dc.Main.OrderDetails do
                    where (od.Quantity > (int16 10) &&
                           o.Freight > 100m)
                    select od.OrderId
                })
            select o.OrderId
        } |> Seq.toList
    Assert.IsNotEmpty(qry)
    Assert.AreEqual(718, qry.Count())


[<Test; Ignore("Not supported nested Group-bys")>]
let ``simple select query with groupBy over groupBy``() = 
    let dc = sql.GetDataContext()

    let qry =
        query {
            for cust in dc.Main.Customers do
            groupBy cust.City into c
            join o in dc.Main.Orders on (c.Key = o.ShipCity)
            groupBy o.ShipName into c2
            select (c2.Key, c2.Count())
        }
    let res = qry |> dict  
    Assert.IsNotEmpty(res)
    Assert.AreEqual(6, res.["London"])

[<Test; Ignore("Not supported. Basically works, but creates 1+N selects, instead of one.")>]
let ``simple select navigation properties``() =
    let dc = sql.GetDataContext SelectOperations.DatabaseSide
    let qry = 
        query {
            for cust in dc.Main.Customers do
            take 2
            select (cust.CustomerId,
                        query {
                            for x in cust.``main.Orders by CustomerID`` do
                            where (x.OrderId>10L)
                            select x.OrderId
                        })
        } |> Map.ofSeq
    let alfkiOrders = qry.["ALFKI"] |> Seq.toList
    Assert.Less(alfkiOrders.Length, 10)
    let oid = alfkiOrders |> Seq.head
    Assert.AreEqual(10643L,oid)

[<Test; SqlCheck.ExpectSql("WHERE", "JOIN")>]
let ``where join order shouldn't matter``() = 
    let dc = sql.GetDataContext()

    let qry1 = 
        query {
            for o in dc.Main.Orders do
            join od in dc.Main.OrderDetails on (o.OrderId=od.OrderId)
            where (o.Freight > 800m)
            select (o.OrderId, od.OrderId)
        } |> Seq.toArray

    let qry2 = 
        query {
            for o in dc.Main.Orders do
            where (o.Freight > 800m)
            join od in dc.Main.OrderDetails on (o.OrderId=od.OrderId)
            select (o.OrderId, od.OrderId)
        } |> Seq.toArray

    let l1 = qry1.Length
    let l2 = qry2.Length
    Assert.AreEqual(l1, l2)
    CollectionAssert.Contains(qry1, (10372L, 10372L))
    CollectionAssert.Contains(qry2, (10372L, 10372L))

[<Test; SqlCheck.ExpectSql("WHERE", "DISTINCT", "IN(")>]
let ``simple select with subquery of subqueries``() =
    let dc = sql.GetDataContext()
    let subquery (subQueryIds:IQueryable<string>) = 
        query {
            for cust in dc.Main.Customers do
            where(subQueryIds.Contains cust.CustomerId)
            select cust.CustomerId
        }
    let subquery2 = 
        query {
            for custc in dc.Main.Customers do
            where(custc.City |=| (query {
                        for ord in dc.Main.Orders do
                        where(ord.ShipCity ="Helsinki")
                        distinct
                        select ord.ShipCity
                    }))
            select custc.CustomerId //"WILMK"
        }
    let initial1 = ["ALFKI"].AsQueryable()
    let initial2 = ["ANATR"].AsQueryable()
    let initial3 = ["AROUT"].AsQueryable()
    let qry = 
        query {
            for cust in dc.Main.Customers do
            where(
                subquery(subquery(subquery(subquery initial1))).Contains(cust.CustomerId) ||
                subquery(subquery(subquery(subquery initial2))).Contains cust.CustomerId || 
                subquery(initial3).Contains cust.CustomerId ||
                subquery2.Contains cust.CustomerId)
            select cust.CustomerId
        }
    let eval = qry |> Seq.toList
    Assert.IsNotEmpty(eval)
    Assert.AreEqual(4, eval.Length)
    Assert.IsTrue(eval.Contains "ANATR")
    
type Employee = {
    EmployeeId : int64
    FirstName : string
    LastName : string
    HireDate : DateTime
}
[<Test; SqlCheck.ExpectSql("LIMIT 5|TOP 5|FETCH NEXT 5", "OFFSET 2")>]
let ``simple mapTo test``() =
    let dc = sql.GetDataContext()
    let qry =
        query {
            for emp in dc.Main.Employees do
            select emp
            skip 2
            take 5
        } 
        |> Seq.map (fun e -> e.MapTo<Employee>())
        // Optional type-mapping can be done as parameter function, e.g.:
        //|> Seq.map (fun e -> e.MapTo<Employee>(function | "EmployeeId", (:? int64 as id) -> Convert.ToInt32(id) |> box | k,v -> v))
        |> Seq.toList
    qry |> Assert.IsNotEmpty
    qry |> List.exists(fun i -> i.FirstName = "Laura") |> Assert.IsTrue

type sqlValueOption = SqlDataProvider<Common.DatabaseProviderTypes.SQLITE, connectionString, CaseSensitivityChange=Common.CaseSensitivityChange.ORIGINAL, UseOptionTypes=FSharp.Data.Sql.Common.NullableColumnType.VALUE_OPTION, ResolutionPath = resolutionPath, SQLiteLibrary=sqliteLib>

[<Test >]
let ``simple select query with different return types valueoptions``() = 
    let dc = sqlValueOption.GetDataContext()
    let qry = 
        query {
            for ord in dc.Main.Orders do
            select (ord.Freight, ord.CustomerId, ord.OrderDate, ord.EmployeeId, ord.OrderId, ord.ShipCity.IsSome)
        } |> Seq.toArray
    
    CollectionAssert.IsNotEmpty qry

[<Test; SqlCheck.ExpectSql("LEFT OUTER JOIN|LEFT JOIN")>]
let ``leftOuterJoin with value-option types yields ValueNone for unmatched columns``() =
    // With VALUE_OPTION, a left-joined column is a ValueOption: ValueNone when there is no match,
    // ValueSome otherwise. (The entity itself is never option-wrapped, so selecting it whole is null.)
    let dc = sqlValueOption.GetDataContext()
    let res =
        query {
            for cust in dc.Main.Customers do
            leftOuterJoin order in dc.Main.Orders on (cust.CustomerId = order.CustomerId.Value) into result
            for order in result.DefaultIfEmpty() do
            select (cust.CustomerId, order.OrderDate)
        } |> Seq.toArray
    // matched customer: the value-option column carries a value
    let alfki = res |> Array.filter (fun (c,_) -> c = "ALFKI")
    Assert.AreEqual(6, alfki.Length)
    Assert.IsTrue(alfki |> Array.forall (fun (_,d) -> ValueOption.isSome d))
    // unmatched customer (no orders): the value-option column is ValueNone (not a default value)
    let fissa = res |> Array.filter (fun (c,_) -> c = "FISSA")
    Assert.AreEqual(1, fissa.Length)
    Assert.IsTrue(ValueOption.isNone (snd fissa.[0]))

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``simple select with ValueOption type query``() =
    let dcv = sqlValueOption.GetDataContext()
    let qry = 
        query {
            for cust in dcv.Main.Customers do
            where (cust.City.IsSome && (cust.City.Value.StartsWith "Lo" || cust.City.Value="Berlin"))
            select cust.City
        } |> Seq.toList

    qry |> Assert.IsNotEmpty

[<Test; SqlCheck.ExpectSql("GROUP BY")>]
let ``simple select with group-by ValueOption type query``() =
    let dcv = sqlValueOption.GetDataContext()
    let qry = 
        query {
            for cust in dcv.Main.Customers do
            groupBy cust.City.IsSome into g
            select(g.Key, g.Count())
        } |> Seq.toList

    let res = qry |> dict
    let trues = res.[true]

    res |> Assert.IsNotEmpty

[<Test; SqlCheck.ExpectSql("GROUP BY")>]
let ``simple select with group-by count distinct type query``() =
    let dcv = sqlValueOption.GetDataContext()
    let qry = 
        query {
            for o in dcv.Main.Orders do
            groupBy o.ShipCity.Value into g
            select(g.Key, g.Select(fun x -> x.Freight.Value).Distinct().Count())
        } |> Seq.toList

    let res = qry |> dict
    let custCount = res.["London"]

    res |> Assert.IsNotEmpty

[<Test; SqlCheck.ExpectSql("WHERE")>]
let ``valueoption copyOfStruct test``() =
    let dcv = sqlValueOption.GetDataContext()
    let qry = 
        query {
            for cust in dcv.Main.Customers do
            where cust.City.IsSome
        } 

    let qtest = qry.Where(fun cust -> cust.PostalCode.IsSome && cust.PostalCode.Value <> "ABC").Select(fun cust -> cust.PostalCode.Value)

    let c = qtest |> Seq.length

    Assert.IsNotNull c

let test_querylogic (customers:IQueryable<sqlValueOption.dataContext.``main.CustomersEntity``>) =
    let itms = 
        query {
            for cust in customers do
            where (cust.City.IsSome && cust.City.Value = "London" && cust.PostalCode.IsSome)
            select cust.PostalCode.Value
        }
    itms |> Seq.toList

[<Test>]
let ``mock for unit-testing: database-table``() =

    let realDb = sqlValueOption.GetDataContext()
    let res = test_querylogic realDb.Main.Customers
    Assert.IsTrue(res.Length > 2)

    let mockCustomers =
        [| {| City = Some "Paris"; PostalCode = None; |}
           {| City = Some "London"; PostalCode = Some "ABC" |}
           {| City = None; PostalCode = Some "123" |}
        |] |> FSharp.Data.Sql.Common.OfflineTools.CreateMockEntities<sqlValueOption.dataContext.``main.CustomersEntity``> "Customers"
    
    let res = test_querylogic mockCustomers
    Assert.AreEqual(1, res.Length)
    

let test_querylogic_cont (ctx:sqlValueOption.dataContext) =
    let itms = 
        query {
            for o in ctx.Main.Orders do
            join cust in ctx.Main.Customers on (o.CustomerId.Value = cust.CustomerId)
            where (cust.City.IsSome && cust.City.Value = "London" && cust.PostalCode.IsSome)
            select (cust.PostalCode.Value, o.OrderDate.Value)
        }
    itms |> Seq.toList

[<Test; SqlCheck.NoSql>]
let ``mock for unit-testing: datacontext``() =
    
    let sampleDataMap =
        [ "main.Customers",
            // Note: CustomerID, not CustomerId. These are DB-field-names, not nice LINQ names.
            [| {| CustomerID = "1"; City = ValueSome "Paris"; PostalCode = ValueNone; |}
               {| CustomerID = "2"; City = ValueSome "London"; PostalCode = ValueSome "ABC" |}
               {| CustomerID = "3"; City = ValueNone; PostalCode = ValueNone |}
            |] :> obj
          "main.Orders",
            [| {| CustomerID = ValueSome "1"; OrderDate = ValueSome DateTime.Today; |}
               {| CustomerID = ValueSome "2"; OrderDate = ValueSome (DateTime(2021,01,01)); |}
               {| CustomerID = ValueSome "2"; OrderDate = ValueSome (DateTime(2020,06,15)); |}
            |] :> obj

            ] |> Map.ofList
    let mockContext = FSharp.Data.Sql.Common.OfflineTools.CreateMockSqlDataContext sampleDataMap

    let res = test_querylogic_cont mockContext

    let _ = mockContext.Main.Customers.``Create(CompanyName)`` "Test create" // shouldn't crash
    mockContext.SubmitUpdates() // do nothing, shouldn't crash

    Assert.AreEqual(2, res.Length)
    ()


// Generated with dc.Main.OrderDetails.TemplateAsRecord
type OrderDetailsRecordVopts = { CustomerId : String voption; EmployeeId : Int64 voption; Freight : Decimal voption; OrderDate : DateTime voption; OrderId : Int64; RequiredDate : DateTime voption; ShipAddress : String voption; ShipCity : String voption; ShipCountry : String voption; ShipName : String voption; ShipPostalCode : String voption; ShipRegion : String voption; ShippedDate : DateTime voption }

type OrderDetailsClassVopts() =
    member val CustomerId = ValueSome "" with get, set
    member val ShipRegion = ValueSome "" with get, set

[<Test >]
let ``simple select query with MapTo with voptions``() = 
    let dc = sqlValueOption.GetDataContext()

    let qry = 
        query {
            for ord in dc.Main.Orders do
            select ord
        } |> Seq.head
    let mapped1 = qry.MapTo<OrderDetailsRecordVopts>()
    let mapped2 = qry.MapTo<OrderDetailsClassVopts>()

    Assert.AreEqual(ValueSome "VINET", mapped1.CustomerId)
    Assert.True(mapped1.ShipRegion.IsNone)
    Assert.AreEqual(ValueSome "VINET", mapped2.CustomerId)
    Assert.True(mapped2.ShipRegion.IsNone)

type OrderDetailsRecordOpts = { CustomerId : String option; EmployeeId : Int64 option; Freight : Decimal option; OrderDate : DateTime option; OrderId : Int64; RequiredDate : DateTime option; ShipAddress : String voption; ShipCity : String option; ShipCountry : String option; ShipName : String option; ShipPostalCode : String option; ShipRegion : String option; ShippedDate : DateTime option }

type OrderDetailsClassOpts() =
    member val CustomerId = Some "" with get, set
    member val ShipRegion = Some "" with get, set

[<Test >]
let ``simple select query with MapTo with options``() = 
    let dc = sqlOption.GetDataContext()

    let qry = 
        query {
            for ord in dc.Main.Orders do
            select ord
        } |> Seq.head
    let mapped1 = qry.MapTo<OrderDetailsRecordOpts>()
    let mapped2 = qry.MapTo<OrderDetailsClassOpts>()

    Assert.AreEqual(Some "VINET", mapped1.CustomerId)
    Assert.True(mapped1.ShipRegion.IsNone)
    Assert.AreEqual(Some "VINET", mapped2.CustomerId)
    Assert.True(mapped2.ShipRegion.IsNone)

[<Test; SqlCheck.ExpectSql("WHERE", "JOIN")>]
let ``exists-subquery correlated over outer join``() =
    let dc = sql.GetDataContext()
    // ground truth client-side
    let orders = query { for o in dc.Main.Orders do select (o.CustomerId, o.OrderId) } |> Seq.toList
    let ods = query { for od in dc.Main.OrderDetails do select (od.OrderId, od.Quantity) } |> Seq.toList
    let bigOrderIds = ods |> List.filter (fun (_,q) -> q > 50s) |> List.map fst |> Set.ofList
    let expected =
        orders |> List.filter (fun (_, oid) -> bigOrderIds.Contains oid) |> List.map snd |> List.sort
    let actual =
        query {
            for cust in dc.Main.Customers do
            join ord in dc.Main.Orders on (cust.CustomerId = ord.CustomerId)
            where (query {
                for od in dc.Main.OrderDetails do
                exists (od.OrderId = ord.OrderId && od.Quantity > 50s)
            })
            select ord.OrderId
        } |> Seq.toList |> List.sort
    Assert.AreEqual(expected, actual)

[<Test; SqlCheck.ExpectSql("WHERE", "JOIN")>]
let ``exists-subquery with inner join correlated over outer join``() =
    let dc = sql.GetDataContext()
    let custIds = query { for c in dc.Main.Customers do select c.CustomerId } |> Seq.toList |> Set.ofList
    let orders = query { for o in dc.Main.Orders do select (o.CustomerId, o.OrderId) } |> Seq.toList
    let ods = query { for od in dc.Main.OrderDetails do select (od.OrderId, od.ProductId) } |> Seq.toList
    let prods = query { for p in dc.Main.Products do select (p.ProductId, p.UnitPrice) } |> Seq.toList |> dict
    let expensiveOrderIds =
        ods |> List.filter (fun (_,pid) -> prods.[pid] > 50m) |> List.map fst |> Set.ofList
    let expected =
        orders
        |> List.filter (fun (cid, oid) -> custIds.Contains cid && expensiveOrderIds.Contains oid)
        |> List.map snd |> List.sort
    let actual =
        query {
            for cust in dc.Main.Customers do
            join ord in dc.Main.Orders on (cust.CustomerId = ord.CustomerId)
            where (query {
                for od in dc.Main.OrderDetails do
                join p in dc.Main.Products on (od.ProductId = p.ProductId)
                exists (od.OrderId = ord.OrderId && p.UnitPrice > 50m)
            })
            select ord.OrderId
        } |> Seq.toList |> List.sort
    Assert.AreEqual(expected, actual)

[<Test; SqlCheck.ExpectSql("WHERE", "JOIN")>]
let ``exists-subquery with inner join correlated to simple outer``() =
    let dc = sql.GetDataContext()
    let orders = query { for o in dc.Main.Orders do select o.OrderId } |> Seq.toList
    let ods = query { for od in dc.Main.OrderDetails do select (od.OrderId, od.ProductId) } |> Seq.toList
    let prods = query { for p in dc.Main.Products do select (p.ProductId, p.UnitPrice) } |> Seq.toList |> dict
    let expensiveOrderIds =
        ods |> List.filter (fun (_,pid) -> prods.[pid] > 50m) |> List.map fst |> Set.ofList
    let expected = orders |> List.filter expensiveOrderIds.Contains |> List.sort
    let actual =
        query {
            for ord in dc.Main.Orders do
            where (query {
                for od in dc.Main.OrderDetails do
                join p in dc.Main.Products on (od.ProductId = p.ProductId)
                exists (od.OrderId = ord.OrderId && p.UnitPrice > 50m)
            })
            select ord.OrderId
        } |> Seq.toList |> List.sort
    Assert.AreEqual(expected, actual)

[<Test; SqlCheck.ExpectSql("WHERE|HAVING", "GROUP BY", "JOIN")>]
let ``groupBy with value-option columns in the key keeps their types``() =
    let dc = sqlValueOption.GetDataContext()
    let actual =
        query {
            for order in dc.Main.Orders do
            join cust in dc.Main.Customers on (order.CustomerId.Value = cust.CustomerId)
            where (cust.Country.Value = "Germany" || cust.Country.Value = "Venezuela")
            groupBy (cust.CustomerId, cust.Region, cust.Fax, order.ShippedDate) into g
            select (g.Key, g.Min(fun (o, _) -> o.OrderId))
        } |> Seq.toArray |> Array.sort
    let expected =
        query {
            for order in dc.Main.Orders do
            join cust in dc.Main.Customers on (order.CustomerId.Value = cust.CustomerId)
            select (cust.Country, cust.CustomerId, cust.Region, cust.Fax, order.ShippedDate, order.OrderId)
        } |> Seq.toArray
        |> Array.filter (fun (country, _, _, _, _, _) -> country = ValueSome "Germany" || country = ValueSome "Venezuela")
        |> Array.groupBy (fun (_, pid, region, fax, shipped, _) -> (pid, region, fax, shipped))
        |> Array.map (fun (key, rows) -> key, rows |> Array.map (fun (_, _, _, _, _, oid) -> oid) |> Array.min)
        |> Array.sort
    Assert.IsTrue(expected |> Array.exists (fun ((_, region, _, _), _) -> region.IsNone))
    Assert.IsTrue(expected |> Array.exists (fun ((_, region, _, _), _) -> region.IsSome))
    Assert.IsTrue(expected |> Array.exists (fun ((_, _, _, shipped), _) -> shipped.IsNone))
    Assert.AreEqual(expected, actual)

[<Test; SqlCheck.ExpectSql("WHERE|HAVING", "GROUP BY", "JOIN")>]
let ``groupBy with option columns in the key keeps their types``() =
    let dc = sqlOption.GetDataContext()
    let actual =
        query {
            for order in dc.Main.Orders do
            join cust in dc.Main.Customers on (order.CustomerId.Value = cust.CustomerId)
            where (cust.Country.Value = "Germany" || cust.Country.Value = "Venezuela")
            groupBy (cust.CustomerId, cust.Region, order.ShippedDate) into g
            select (g.Key, g.Count())
        } |> Seq.toArray |> Array.sort
    let expected =
        query {
            for order in dc.Main.Orders do
            join cust in dc.Main.Customers on (order.CustomerId.Value = cust.CustomerId)
            select (cust.Country, cust.CustomerId, cust.Region, order.ShippedDate)
        } |> Seq.toArray
        |> Array.filter (fun (country, _, _, _) -> country = Some "Germany" || country = Some "Venezuela")
        |> Array.countBy (fun (_, pid, region, shipped) -> (pid, region, shipped))
        |> Array.sort
    Assert.IsTrue(expected |> Array.exists (fun ((_, _, shipped), _) -> shipped.IsNone))
    Assert.AreEqual(expected, actual)

[<Test; SqlCheck.ExpectSql("WHERE|HAVING", "GROUP BY", "JOIN")>]
let ``groupBy with a computed IsSome in the key``() =
    let dc = sqlValueOption.GetDataContext()
    let actual =
        query {
            for order in dc.Main.Orders do
            join cust in dc.Main.Customers on (order.CustomerId.Value = cust.CustomerId)
            where (cust.Country.Value = "Germany" || cust.Country.Value = "Venezuela")
            groupBy (cust.CustomerId, order.ShipCountry, order.ShippedDate.IsSome) into g
            select (g.Key, g.Count())
        } |> Seq.toArray |> Array.sort
    let expected =
        query {
            for order in dc.Main.Orders do
            join cust in dc.Main.Customers on (order.CustomerId.Value = cust.CustomerId)
            select (cust.Country, cust.CustomerId, order.ShipCountry, order.ShippedDate)
        } |> Seq.toArray
        |> Array.filter (fun (country, _, _, _) -> country = ValueSome "Germany" || country = ValueSome "Venezuela")
        |> Array.countBy (fun (_, pid, shipCountry, shipped) -> (pid, shipCountry, shipped.IsSome))
        |> Array.sort
    Assert.IsTrue(expected |> Array.exists (fun ((_, _, shipped), _) -> not shipped))
    Assert.AreEqual(expected, actual)

[<Test; SqlCheck.ExpectSql("GROUP BY")>]
let ``groupBy with two computed keys and no join gives each key its own result name``() =
    let dc = sqlValueOption.GetDataContext()
    let commands = System.Collections.Concurrent.ConcurrentQueue<string>()
    let capture = Handler<Common.QueryEvents.SqlEventData>(fun _ e -> commands.Enqueue e.Command)
    Common.QueryEvents.SqlQueryEvent.AddHandler capture
    try
        let actual =
            query {
                for order in dc.Main.Orders do
                groupBy (order.ShippedDate.IsSome, order.ShipRegion.IsNone) into g
                select (g.Key, g.Count())
            } |> Seq.toArray |> Array.sort
        let expected =
            query {
                for order in dc.Main.Orders do
                select (order.ShippedDate, order.ShipRegion)
            } |> Seq.toArray
            |> Array.countBy (fun (shipped, region) -> (shipped.IsSome, region.IsNone))
            |> Array.sort
        // Both keys vary, so a lost key would show
        Assert.IsTrue(expected |> Array.exists (fun ((shipped, _), _) -> not shipped))
        Assert.IsTrue(expected |> Array.exists (fun ((_, noRegion), _) -> noRegion))
        Assert.AreEqual(expected, actual)
        // Unaliased, PostgreSQL and SQL Server return both CASE columns under one name
        let grouped = commands |> Seq.find (fun command -> command.Contains "GROUP BY")
        StringAssert.Contains(" as sqlp_key0", grouped)
        StringAssert.Contains(" as sqlp_key1", grouped)
    finally
        Common.QueryEvents.SqlQueryEvent.RemoveHandler capture

[<Test; SqlCheck.NoSql>]
let ``a computed group key's alias differs from the names of the key's plain columns``() =
    let computed = CanonicalOperation(CanonicalOp.ToUpper, KeyColumn "City")
    let alias (plainNames: string list) =
        let keys = ("", computed) :: [ for name in plainNames -> "", KeyColumn name ]
        Common.CommonTasks.groupKeyColumn keys 0 computed "UPPER(City)" "UPPER(City)"
    Assert.AreEqual("UPPER(City) as sqlp_key0", alias [ "Country" ])
    Assert.AreEqual("UPPER(City) as sqlp_key0_", alias [ "SQLP_KEY0" ])
    Assert.AreEqual("UPPER(City) as sqlp_key0__", alias [ "sqlp_key0"; "sqlp_key0_" ])
    // A single computed key keeps the provider's entry
    Assert.AreEqual("UPPER(City)", Common.CommonTasks.groupKeyColumn [ "", computed ] 0 computed "UPPER(City)" "UPPER(City)")

// The typed conflict methods read the setters of option and value-option columns too, unwrapping a constant
[<Test; SqlCheck.NoSql>]
let ``typed conflict handling reads option and value-option columns``() =
    let dc = sqlOption.GetDataContext()
    let row = dc.Main.Customers.Create()
    row.OnConflictUpdate((fun c -> c.CustomerId), fun existing inserted ->
        existing.Region <- inserted.Region
        existing.Fax <- Some "fax"
        existing.Phone <- None)
    Assert.AreEqual(
        Common.OnConflict.UpdateOn([ "CustomerID" ], [ Common.Inserted "Region"; Common.Constant("Fax", box "fax"); Common.Constant("Phone", null) ]),
        row.OnConflict)
    dc.ClearUpdates() |> ignore

    let dv = sqlValueOption.GetDataContext()
    let row2 = dv.Main.Customers.Create()
    row2.OnConflictUpdate((fun c -> (c.CustomerId, c.CompanyName)), fun existing _ -> existing.Fax <- ValueSome "fax")
    Assert.AreEqual(
        Common.OnConflict.UpdateOn([ "CustomerID"; "CompanyName" ], [ Common.Constant("Fax", box "fax") ]),
        row2.OnConflict)
    dv.ClearUpdates() |> ignore
