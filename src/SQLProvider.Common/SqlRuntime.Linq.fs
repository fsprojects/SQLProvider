namespace FSharp.Data.Sql.Runtime

open System
open System.Collections
open System.Collections.Concurrent
open System.Collections.Generic
open System.Data
open System.Data.Common
open System.Reflection

open FSharp.Data.Sql
open FSharp.Data.Sql.Common
open FSharp.Data.Sql.Common.Utilities
open FSharp.Data.Sql.QueryExpression
open FSharp.Data.Sql.Schema

type CastTupleMaker<'T1,'T2,'T3,'T4,'T5,'T6,'T7> = 
    static member makeTuple2(t1:obj, t2:obj) = 
        (t1 :?> 'T1, t2 :?> 'T2) |> box
    static member makeTuple3(t1:obj, t2:obj, t3:obj) = 
        (t1 :?> 'T1, t2 :?> 'T2, t3 :?> 'T3) |> box
    static member makeTuple4(t1:obj, t2:obj, t3:obj, t4:obj) = 
        (t1 :?> 'T1, t2 :?> 'T2, t3 :?> 'T3, t4 :?> 'T4) |> box
    static member makeTuple5(t1:obj, t2:obj, t3:obj, t4:obj, t5:obj) = 
        (t1 :?> 'T1, t2 :?> 'T2, t3 :?> 'T3, t4 :?> 'T4, t5 :?> 'T5) |> box
    static member makeTuple6(t1:obj, t2:obj, t3:obj, t4:obj, t5:obj, t6:obj) = 
        (t1 :?> 'T1, t2 :?> 'T2, t3 :?> 'T3, t4 :?> 'T4, t5 :?> 'T5, t6 :?> 'T6) |> box
    static member makeTuple7(t1:obj, t2:obj, t3:obj, t4:obj, t5:obj, t6:obj, t7:obj) = 
        (t1 :?> 'T1, t2 :?> 'T2, t3 :?> 'T3, t4 :?> 'T4, t5 :?> 'T5, t6 :?> 'T6, t7 :?> 'T7) |> box

module internal QueryImplementation =
    open System.Linq
    open System.Linq.Expressions
    open Patterns

    type IWithSqlService =
        abstract DataContext : ISqlDataContext
        abstract SqlExpression : SqlExp
        abstract TupleIndex : string ResizeArray // indexes where in the anonymous object created by the compiler during a select many that each entity alias appears
        abstract Provider : ISqlProvider
    
    /// Interface for async enumerations as .NET doesn't have it out-of-the-box
    type IAsyncEnumerable<'T> =
        abstract GetAsyncEnumerator : unit -> System.Threading.Tasks.Task<IEnumerator<'T>>
    type IAsyncEnumerable =
        abstract EvaluateQuery : unit -> System.Threading.Tasks.Task<unit>

    let private memberwiseClone = typeof<obj>.GetMethod("MemberwiseClone", BindingFlags.Instance ||| BindingFlags.NonPublic)

    /// Copy of a command parameter under a new name. The source parameter is not modified.
    let private copyParameterWithName (name:string) (p:IDbDataParameter) : IDbDataParameter =
        let copy =
            match p with
            | :? ICloneable as c -> c.Clone() :?> IDbDataParameter
            | _ ->
                // Field copy, not property copy: getters such as Size report defaults for unset values,
                // and setting them explicitly changes the binding (e.g. Size = 0 truncates a SqliteParameter value).
                memberwiseClone.Invoke(p, [||]) :?> IDbDataParameter
        copy.ParameterName <- name
        copy

    /// Renames the parameters of a sub-query so they cannot collide with the parameters of the enclosing query.
    /// Parameter objects stored in the sub-query (including those of its own nested sub-queries) are shared by
    /// every query that embeds it, so renamed copies are returned instead of mutating them.
    let internal renameNestedParameters (nestedPrefix:string) (query:string) (parameters:IDbDataParameter seq) =
        let renamed =
            parameters
            |> Seq.map(fun p -> copyParameterWithName (p.ParameterName.Replace("@param", nestedPrefix)) p)
            |> Seq.toArray
        let subquery =
            let paramfixed = query.Replace("@param", nestedPrefix)
            if paramfixed.EndsWith ";" then paramfixed.Substring(0, paramfixed.Length-1) else paramfixed
        subquery, renamed

    /// Try to detect if IQueryable is a database query.
    /// It can be e.g. direct SQLProvider IWithSqlService (great)
    /// or annoyingly a source inside a wrapper like WhereSelectEnumerableIterator, where it needs to be updated
    let findSqlService (iq:Linq.IQueryable<'T>) = 
        match iq with
        | :? IWithSqlService as svc -> Some svc, None
        | :? System.Linq.EnumerableQuery as eq ->
            let enuProp = eq.GetType().GetProperty("Enumerable", BindingFlags.NonPublic ||| BindingFlags.Instance)
            if isNull enuProp then
                let expProp = eq.GetType().GetProperty("Expression", BindingFlags.NonPublic ||| BindingFlags.Instance)
                if isNull expProp then None, None
                else
                let exp = expProp.GetValue(eq, null)
                if isNull exp then None, None
                else
                match exp with
                | :? Expression as e ->
                    match e with
                    | MethodCall(None, _, [Constant( :? IWithSqlService as svc, _)]) -> Some svc, None
                    | _ -> None, None
                | _ -> None, None
            else
            let enu = enuProp.GetValue(eq, null)
            if isNull enu then None, None
            else
            let srcProp = enu.GetType().GetField("source", BindingFlags.NonPublic ||| BindingFlags.Instance)
            if isNull srcProp then None, None
            else
            let src = srcProp.GetValue enu
            match src with
            | :? IWithSqlService as svc when not(isNull src) ->
                //let srcItemType = srcProp.GetType().Fiel
                let genArgs = src.GetType().GetGenericArguments()
                if genArgs.Length <> 1 then None, None
                else
                let tTyp = genArgs.[0]
                Some svc, Some (fun (queryResultsourcePropertyReplacement : IEnumerable) ->
                                    let count =
                                        match queryResultsourcePropertyReplacement with
                                        | :? System.Collections.ICollection as ic -> ic.Count
                                        | _ ->
                                            let mutable count = 0
                                            for obj in queryResultsourcePropertyReplacement do
                                                count <- count + 1
                                            count
                                    let enu2 = queryResultsourcePropertyReplacement.GetEnumerator()
                                    let arr = Array.CreateInstance(tTyp, count)
                                    let mutable i = 0
                                    while enu2.MoveNext() do
                                        arr.SetValue(enu2.Current, i)
                                        i <- i + 1
                                    srcProp.SetValue(enu, (box arr))
                                )
            | _ -> None, None
        | _ -> None, None

    /// A lock clause ends a whole statement: the database takes none inside another query.
    let refuseLockedSubquery (subquery: IWithSqlService) =
        if subquery.SqlExpression.locksRows() then
            failwith "A query locked with Seq.lockForUpdate can't be a sub-query (IN, EXISTS or one side of a union): lock the outer query instead."

    let (|SourceWithQueryData|_|) = function Constant ((:? IWithSqlService as org), _)    -> Some org | _ -> None
    [<return: Struct>]
    let (|RelDirection|_|)        = function Constant ((:? RelationshipDirection as s),_) -> ValueSome s   | _ -> ValueNone

    let (|OptionalOuterJoin|) e =
        match e with
        | MethodCall(None, (!!), [inner]) -> (true,inner)
        | MethodCall(None,MethodWithName "op_BangBang", [inner]) -> (true,inner)
        | _ -> (false,e)

    let inline internal invokeEntitiesListAvoidingDynamicInvoke (results:IEnumerable<SqlEntity>) (projector:Delegate) =
        let returnType = projector.Method.ReturnType
        if returnType.IsClass then // Try to avoid the slow DynamicInvoke on basic types
            let invoker = projector :?> Func<SqlEntity, _> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
        else

        let isValueOption = Utilities.isVOpt returnType && returnType.GenericTypeArguments.Length = 1

        if isValueOption then
            if   Type.(=)(returnType, typeof<ValueOption<String>>) then let invoker = projector :?> Func<SqlEntity, ValueOption<String>> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
            elif Type.(=)(returnType, typeof<ValueOption<Decimal>>) then let invoker = projector :?> Func<SqlEntity, ValueOption<Decimal>> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
            elif Type.(=)(returnType, typeof<ValueOption<Int64>>) then let invoker = projector :?> Func<SqlEntity, ValueOption<Int64>> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
            elif Type.(=)(returnType, typeof<ValueOption<Int32>>) then let invoker = projector :?> Func<SqlEntity, ValueOption<Int32>> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
            elif Type.(=)(returnType, typeof<ValueOption<DateTime>>) then let invoker = projector :?> Func<SqlEntity, ValueOption<DateTime>> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
            elif Type.(=)(returnType, typeof<ValueOption<Boolean>>) then let invoker = projector :?> Func<SqlEntity, ValueOption<Boolean>> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
            elif Type.(=)(returnType, typeof<ValueOption<Guid>>) then let invoker = projector :?> Func<SqlEntity, ValueOption<Guid>> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
            elif Type.(=)(returnType, typeof<ValueOption<Single>>) then let invoker = projector :?> Func<SqlEntity, ValueOption<Single>> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
            elif Type.(=)(returnType, typeof<ValueOption<Int16>>) then let invoker = projector :?> Func<SqlEntity, ValueOption<Int16>> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
            elif Type.(=)(returnType, typeof<ValueOption<UInt32>>) then let invoker = projector :?> Func<SqlEntity, ValueOption<UInt32>> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
            elif Type.(=)(returnType, typeof<ValueOption<UInt16>>) then let invoker = projector :?> Func<SqlEntity, ValueOption<UInt16>> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
            elif Type.(=)(returnType, typeof<ValueOption<UInt64>>) then let invoker = projector :?> Func<SqlEntity, ValueOption<UInt64>> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
            elif Type.(=)(returnType, typeof<ValueOption<Byte>>) then let invoker = projector :?> Func<SqlEntity, ValueOption<Byte>> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
            elif Type.(=)(returnType, typeof<ValueOption<SByte>>) then let invoker = projector :?> Func<SqlEntity, ValueOption<SByte>> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
            elif Type.(=)(returnType, typeof<ValueOption<Char>>) then let invoker = projector :?> Func<SqlEntity, ValueOption<Char>> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
            elif Type.(=)(returnType, typeof<ValueOption<DateTimeOffset>>) then let invoker = projector :?> Func<SqlEntity, ValueOption<DateTimeOffset>> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
            elif Type.(=)(returnType, typeof<ValueOption<TimeSpan>>) then let invoker = projector :?> Func<SqlEntity, ValueOption<TimeSpan>> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
            elif Type.(=)(returnType, typeof<ValueOption<bigint>>) then let invoker = projector :?> Func<SqlEntity, ValueOption<bigint>> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
            else
                seq { for e in results -> projector.DynamicInvoke e } |> Seq.cache :> System.Collections.IEnumerable
        elif   Type.(=)(returnType, typeof<Decimal>) then let invoker = projector :?> Func<SqlEntity, Decimal> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
        elif Type.(=)(returnType, typeof<Int64>) then let invoker = projector :?> Func<SqlEntity, Int64> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
        elif Type.(=)(returnType, typeof<DateTime>) then let invoker = projector :?> Func<SqlEntity, DateTime> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
        elif Type.(=)(returnType, typeof<Guid>) then let invoker = projector :?> Func<SqlEntity, Guid> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
        elif Type.(=)(returnType, typeof<Int32>) then let invoker = projector :?> Func<SqlEntity, Int32> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
        elif Type.(=)(returnType, typeof<Boolean>) then let invoker = projector :?> Func<SqlEntity, Boolean> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
        elif Type.(=)(returnType, typeof<Single>) then let invoker = projector :?> Func<SqlEntity, Single> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
        elif Type.(=)(returnType, typeof<Int16>) then let invoker = projector :?> Func<SqlEntity, Int16> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
        elif Type.(=)(returnType, typeof<UInt32>) then let invoker = projector :?> Func<SqlEntity, UInt32> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
        elif Type.(=)(returnType, typeof<UInt16>) then let invoker = projector :?> Func<SqlEntity, UInt16> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
        elif Type.(=)(returnType, typeof<UInt64>) then let invoker = projector :?> Func<SqlEntity, UInt64> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
        elif Type.(=)(returnType, typeof<Byte>) then let invoker = projector :?> Func<SqlEntity, Byte> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
        elif Type.(=)(returnType, typeof<SByte>) then let invoker = projector :?> Func<SqlEntity, SByte> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
        elif Type.(=)(returnType, typeof<Char>) then let invoker = projector :?> Func<SqlEntity, Char> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
        elif Type.(=)(returnType, typeof<DateTimeOffset>) then let invoker = projector :?> Func<SqlEntity, DateTimeOffset> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
        elif Type.(=)(returnType, typeof<TimeSpan>) then let invoker = projector :?> Func<SqlEntity, TimeSpan> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
        elif Type.(=)(returnType, typeof<bigint>) then let invoker = projector :?> Func<SqlEntity, bigint> in seq { for e in results -> invoker.Invoke e } |> Seq.cache :> System.Collections.IEnumerable
        else
            seq { for e in results -> projector.DynamicInvoke e } |> Seq.cache :> System.Collections.IEnumerable

#if DEBUG
    let parseGroupByQueryResults (projector:Delegate) (results:SqlEntity[]) (groupKeys:string list) =
#else
    let inline internal parseGroupByQueryResults (projector:Delegate) (results:SqlEntity[]) (groupKeys:string list) =
#endif
                let args = projector.GetType().GenericTypeArguments
                let keyType, keyConstructor, itemEntityType, perRowProjector =
                    if Common.Utilities.isGrp args.[0] then
                        if args.[0].GenericTypeArguments.Length = 0 then None, None, typeof<SqlEntity>, None
                        else
                            let kt = args.[0].GenericTypeArguments.[0]
                            let itmType = if args.[0].GenericTypeArguments.Length > 1 then args.[0].GenericTypeArguments.[1] else typeof<SqlEntity>
                            if Type.(=) (kt, typeof<obj>) then None, None, itmType, None
                            else
                                let tyo = typedefof<GroupResultItems<_,SqlEntity>>.MakeGenericType(kt, itmType)
                                Some kt, Some (tyo.GetConstructors()), itmType, None
                    else
                        let baseItmType = typeof<Microsoft.FSharp.Linq.RuntimeHelpers.AnonymousObject<SqlEntity,SqlEntity>>
                        let genOpt = args.[0].GenericTypeArguments |> Array.tryFind Common.Utilities.isGrp
                        match genOpt with
                        | None ->
                            // GroupValBy without a later projection: the projector is the element selector,
                            // applied per row, and the groups are returned as-is.
                            None, None, args.[1], Some projector
                        | Some gen when gen.GenericTypeArguments.Length = 0 -> None, None, baseItmType, None
                        | Some gen ->
                            let kt = gen.GenericTypeArguments.[0]
                            let itmType = if gen.GenericTypeArguments.Length > 1 then gen.GenericTypeArguments.[1] else baseItmType
                            if Type.(=) (kt, typeof<obj>) then None, None, itmType, None
                            else
                                let tyo = typedefof<GroupResultItems<_,_>>.MakeGenericType(kt, itmType)
                                Some kt, Some (tyo.GetConstructors()), itmType, None

                let getval (key:obj) idx = 
                    if keyType.Value.IsGenericType then
                        Utilities.convertTypes key keyType.Value.GenericTypeArguments.[idx]
                    else key
                
                let tup2, tup3, tup4, tup5, tup6, tup7 = 
                    let genArg idx = 
                        if keyType |> Option.exists (fun v -> v.GenericTypeArguments.Length > idx) then
                            keyType.Value.GenericTypeArguments.[idx]
                        else typeof<Object>
                    let tup =
                        typedefof<CastTupleMaker<_,_,_,_,_,_,_>>.MakeGenericType(
                            genArg 0, genArg 1, genArg 2, genArg 3, genArg 4, genArg 5, genArg 6
                        )
                    tup.GetMethod("makeTuple2"), tup.GetMethod("makeTuple3"), tup.GetMethod("makeTuple4"),
                    tup.GetMethod("makeTuple5"), tup.GetMethod("makeTuple6"), tup.GetMethod("makeTuple7")

                let aggregates = Set.ofArray [|"COUNT_"; "COUNTD_"; "MIN_"; "MAX_"; "SUM_"; "AVG_";"STDDEV_";"VAR_"|]
                let normalizeKeyName (k:string) =
                    // group-key columns are aliased e.g. as [City], [cust].[City], `City` or "City" depending on the provider
                    let k = match k.LastIndexOf '.' with -1 -> k | i -> k.Substring(i+1)
                    k.Trim [|'['; ']'; '`'; '"'|]
                // do group-read
                let collected =
                    results |> Array.map(fun (e:SqlEntity) ->
                        // Alias is '[Sum_Column]'
                        let data =
                            let nonAggregates = e.ColumnValues |> Seq.filter(fun (key, _) -> aggregates |> Set.exists key.Contains |> not) |> Seq.toArray
                            if perRowProjector.IsNone then nonAggregates
                            else
                                // GroupValBy result rows contain the group-key columns and the selected value columns: pick the keys.
                                match nonAggregates |> Array.filter(fun (key, _) -> groupKeys |> List.contains (normalizeKeyName key)) with
                                | [||] -> nonAggregates
                                | keycols -> keycols
                        let entity =
                            match perRowProjector with
                            | Some p -> p.DynamicInvoke e
                            | None ->
                                if Type.(=)(itemEntityType, typeof<SqlEntity>) then box e
                                elif Type.(=)(itemEntityType, typeof<Tuple<SqlEntity,SqlEntity>>) then
                                        box(Tuple<_,_>(e, e))
                                elif Type.(=)(itemEntityType, typeof<Tuple<SqlEntity,SqlEntity,SqlEntity>>) then
                                        box(Tuple<_,_,_>(e, e, e))
                                elif Type.(=)(itemEntityType, typeof<Tuple<SqlEntity,SqlEntity,SqlEntity,SqlEntity>>) then
                                        box(Tuple<_,_,_,_>(e, e, e, e))
                                elif Type.(=)(itemEntityType, typeof<Microsoft.FSharp.Linq.RuntimeHelpers.AnonymousObject<SqlEntity,SqlEntity>>) then
                                        box(Microsoft.FSharp.Linq.RuntimeHelpers.AnonymousObject<_,_>(e, e))
                                elif Type.(=)(itemEntityType, typeof<Microsoft.FSharp.Linq.RuntimeHelpers.AnonymousObject<SqlEntity,SqlEntity,SqlEntity>>) then
                                        box(Microsoft.FSharp.Linq.RuntimeHelpers.AnonymousObject<_,_,_>(e, e, e))
                                elif Type.(=)(itemEntityType, typeof<Microsoft.FSharp.Linq.RuntimeHelpers.AnonymousObject<SqlEntity,SqlEntity,SqlEntity,SqlEntity>>) then
                                        box(Microsoft.FSharp.Linq.RuntimeHelpers.AnonymousObject<_,_,_,_>(e, e, e, e))
                                else
                                    // Same structural placeholder as the fixed-shape cases above, but for
                                    // arbitrary join-row shapes: a groupBy after a leftOuterJoin / groupJoin
                                    // carries the flattened group as an IEnumerable<SqlEntity> slot, and
                                    // chained joins nest the tuples.
                                    let rec makeGroupItem (t:Type) : obj =
                                        if Type.(=)(t, typeof<SqlEntity>) then box e
                                        elif Type.(=)(t, typeof<System.Collections.Generic.IEnumerable<SqlEntity>>) then box (Seq.singleton e)
                                        elif t.IsGenericType
                                             && (let g = t.GetGenericTypeDefinition()
                                                 g.Name.StartsWith "AnonymousObject" || g.Name.StartsWith "Tuple`") then
                                            Activator.CreateInstance(t, t.GenericTypeArguments |> Array.map makeGroupItem)
                                        else failwith ("Not supported grouping: " + itemEntityType.Name)
                                    makeGroupItem itemEntityType
                            
                        match data with
                        | [||] -> 
                            let ty = typedefof<GroupResultItems<_,_>>.MakeGenericType(typeof<int>, itemEntityType)
                            ty.GetConstructors().[1].Invoke [|"";1;entity|]
                        | [|keyname, keyvalue|] -> 
                            match keyType with
                            | Some keyTypev ->
                                let x = 
                                    let b = Utilities.convertTypes keyvalue keyTypev |> unbox
                                    if Type.(=)(b.GetType(), typeof<obj>) then unbox b else b
                                keyConstructor.Value.[1].Invoke [|keyname; x; entity;|]
                            | None ->
                                let ty = typedefof<GroupResultItems<_,_>>.MakeGenericType(keyvalue.GetType(), itemEntityType)
                                ty.GetConstructors().[1].Invoke [|keyname; keyvalue; entity;|]
                        | [|kn1, kv1; kn2, kv2|] ->
                            match keyType with
                            | Some v ->
                                let v1, v2 = getval kv1 0, getval kv2 1
                                keyConstructor.Value.[2].Invoke [|(kn1,kn2); tup2.Invoke(null, [|v1;v2|]); entity;|]
                            | None ->
                                let kv1Type, kv2Type = kv1.GetType(),kv2.GetType()
                                let tRes = typedefof<Tuple<_,_>>.MakeGenericType(kv1Type,kv2Type)
                                let ty = typedefof<GroupResultItems<_,_>>.MakeGenericType(tRes, itemEntityType)
                                ty.GetConstructors().[2].Invoke [|(kn1,kn2); Activator.CreateInstance(tRes, [|kv1; kv2|]); entity;|]
                        | [|kn1, kv1; kn2, kv2; kn3, kv3|] ->
                            match keyType with
                            | Some _ ->
                                let v1, v2, v3 = getval kv1 0, getval kv2 1, getval kv3 2
                                keyConstructor.Value.[3].Invoke [|(kn1,kn2,kn3); tup3.Invoke(null, [|v1;v2;v3|]); entity;|]
                            | None ->
                                let kv1Type, kv2Type, kv3Type = kv1.GetType(),kv2.GetType(),kv3.GetType()
                                let tRes = typedefof<Tuple<_,_,_>>.MakeGenericType(kv1Type,kv2Type,kv3Type)
                                let ty = typedefof<GroupResultItems<_,_>>.MakeGenericType(tRes, itemEntityType)
                                ty.GetConstructors().[3].Invoke [|(kn1,kn2,kn3); Activator.CreateInstance(tRes, [|kv1; kv2; kv3|]); entity;|]
                        | [|kn1, kv1; kn2, kv2; kn3, kv3; kn4, kv4|] ->
                            match keyType with
                            | Some _ ->
                                let v1, v2, v3, v4 = getval kv1 0, getval kv2 1, getval kv3 2, getval kv4 3
                                keyConstructor.Value.[4].Invoke [|(kn1,kn2,kn3,kn4); tup4.Invoke(null, [|v1;v2;v3;v4|]); entity;|]
                            | None ->
                                let kv1Type, kv2Type, kv3Type, kv4Type = kv1.GetType(),kv2.GetType(),kv3.GetType(),kv4.GetType()
                                let tRes = typedefof<Tuple<_,_,_,_>>.MakeGenericType(kv1Type,kv2Type,kv3Type,kv4Type)
                                let ty = typedefof<GroupResultItems<_,_>>.MakeGenericType(tRes, itemEntityType)
                                ty.GetConstructors().[4].Invoke [|(kn1,kn2,kn3,kn4); Activator.CreateInstance(tRes, [|kv1; kv2; kv3; kv4|]); entity;|]
                        | [|kn1, kv1; kn2, kv2; kn3, kv3; kn4, kv4; kn5, kv5|] when keyType.IsSome ->
                            let v1, v2, v3, v4, v5 = getval kv1 0, getval kv2 1, getval kv3 2, getval kv4 3, getval kv5 4
                            keyConstructor.Value.[5].Invoke [|(kn1,kn2,kn3,kn4,kn5); tup5.Invoke(null, [|v1;v2;v3;v4;v5|]); entity;|]
                        | [|kn1, kv1; kn2, kv2; kn3, kv3; kn4, kv4; kn5, kv5; kn6, kv6|] when keyType.IsSome ->
                            let v1, v2, v3, v4, v5, v6 = getval kv1 0, getval kv2 1, getval kv3 2, getval kv4 3, getval kv5 4, getval kv6 5
                            keyConstructor.Value.[6].Invoke [|(kn1,kn2,kn3,kn4,kn5,kn6); tup6.Invoke(null, [|v1;v2;v3;v4;v5;v6|]); entity;|]
                        | [|kn1, kv1; kn2, kv2; kn3, kv3; kn4, kv4; kn5, kv5; kn6, kv6; kn7, kv7|] when keyType.IsSome ->
                            let v1, v2, v3, v4, v5, v6, v7 = getval kv1 0, getval kv2 1, getval kv3 2, getval kv4 3, getval kv5 4, getval kv6 5, getval kv7 6
                            keyConstructor.Value.[0].Invoke [|(kn1,kn2,kn3,kn4,kn5,kn6,kn7); tup7.Invoke(null, [|v1;v2;v3;v4;v5;v6;v7|]); entity;|]
                        | lst -> failwith("Complex key columns not supported yet (" + String.Join(",", lst) + ")")
                    )// :?> IGrouping<_, _>)
                if perRowProjector.IsSome then
                    // GroupValBy: the projector was already applied per row, so the groups are the result
                    seq { for e in collected -> e } |> Seq.cache :> System.Collections.IEnumerable
                else
                    seq { for e in collected -> projector.DynamicInvoke e } |> Seq.cache :> System.Collections.IEnumerable

    let executeQuery (dc:ISqlDataContext) (provider:ISqlProvider) sqlExp ti =
        use con = provider.CreateConnection dc.ConnectionString
        let (query,parameters,projector,baseTable) = QueryExpressionTransformer.convertExpression sqlExp ti con provider false (dc.SqlOperationsInSelect=SelectOperations.DatabaseSide)
        Common.QueryEvents.PublishSqlQuery con.ConnectionString query parameters
        // todo: make this lazily evaluated? or optionally so. but have to deal with disposing stuff somehow
        use cmd = provider.CreateCommand(con,query)
        if dc.CommandTimeout.IsSome then
            cmd.CommandTimeout <- dc.CommandTimeout.Value
        for p in parameters do cmd.Parameters.Add p |> ignore
        let groupByInfo = sqlExp.hasGroupBy()
        let isGroypBy = groupByInfo.IsSome && projector.GetType().GenericTypeArguments.Length > 0
        let columns = provider.GetColumns(con, baseTable)
        if con.State <> ConnectionState.Open then con.Open()
        use reader = cmd.ExecuteReader()
        let results = dc.ReadEntities(baseTable.FullName, columns, reader)
        reader.Close()
        if provider.CloseConnectionAfterQuery && con.State <> ConnectionState.Closed then con.Close() //else get 'COM object that has been separated from its underlying RCW cannot be used.'
        if not isGroypBy then
            invokeEntitiesListAvoidingDynamicInvoke results projector
        else
            let groupKeys = match groupByInfo with Some(_,cols) -> cols |> List.map (snd >> Common.Utilities.getBaseColumnName) | None -> []
            parseGroupByQueryResults projector results groupKeys

    let executeQueryAsync (dc:ISqlDataContext) (provider:ISqlProvider) sqlExp ti =
       task {
           use con = provider.CreateConnection dc.ConnectionString :?> DbConnection
           let (query,parameters,projector,baseTable) = QueryExpressionTransformer.convertExpression sqlExp ti con provider false (dc.SqlOperationsInSelect=SelectOperations.DatabaseSide)
           Common.QueryEvents.PublishSqlQuery con.ConnectionString  query parameters
           // todo: make this lazily evaluated? or optionally so. but have to deal with disposing stuff somehow
           use cmd = provider.CreateCommand(con,query) :?> DbCommand
           if dc.CommandTimeout.IsSome then
               cmd.CommandTimeout <- dc.CommandTimeout.Value
           for p in parameters do cmd.Parameters.Add p |> ignore
           let groupByInfo = sqlExp.hasGroupBy()
           let isGroypBy = groupByInfo.IsSome && projector.GetType().GenericTypeArguments.Length > 0
           let columns = provider.GetColumns(con, baseTable) // TODO : provider.GetColumnsAsync() ??
           if con.State <> ConnectionState.Open then
                do! con.OpenAsync() 
           if (con.State <> ConnectionState.Open) then // Just ensure, as not all the providers seems to work so great with OpenAsync.
                if (con.State <> ConnectionState.Closed) && provider.CloseConnectionAfterQuery then con.Close()
                con.Open()
           use! reader = cmd.ExecuteReaderAsync() 
           let! results = dc.ReadEntitiesAsync(baseTable.FullName, columns, reader)
           reader.Close()
           if provider.CloseConnectionAfterQuery then con.Close() //else get 'COM object that has been separated from its underlying RCW cannot be used.'
           return
               if not isGroypBy then
                    invokeEntitiesListAvoidingDynamicInvoke results projector
               else
                    let groupKeys = match groupByInfo with Some(_,cols) -> cols |> List.map (snd >> Common.Utilities.getBaseColumnName) | None -> []
                    parseGroupByQueryResults projector results groupKeys
       }

    let executeQueryScalar (dc:ISqlDataContext) (provider:ISqlProvider) sqlExp ti =
       use con = provider.CreateConnection dc.ConnectionString
       con.Open()
       let (query,parameters,_,_) = QueryExpressionTransformer.convertExpression sqlExp ti con provider false true
       Common.QueryEvents.PublishSqlQuery con.ConnectionString  query parameters
       use cmd = provider.CreateCommand(con,query)
       if dc.CommandTimeout.IsSome then
           cmd.CommandTimeout <- dc.CommandTimeout.Value
       for p in parameters do cmd.Parameters.Add p |> ignore
       // ignore any generated projection and just expect a single integer back
       if con.State <> ConnectionState.Open then con.Open()
       let result = cmd.ExecuteScalar()
       if provider.CloseConnectionAfterQuery then con.Close() //else get 'COM object that has been separated from its underlying RCW cannot be used.'
       result

    let executeQueryScalarAsync (dc:ISqlDataContext) (provider:ISqlProvider) sqlExp ti =
       task {
           use con = provider.CreateConnection dc.ConnectionString :?> DbConnection
           do! con.OpenAsync()
           let (query,parameters,_,_) = QueryExpressionTransformer.convertExpression sqlExp ti con provider false true
           Common.QueryEvents.PublishSqlQuery con.ConnectionString query parameters
           use cmd = provider.CreateCommand(con,query) :?> DbCommand
           if dc.CommandTimeout.IsSome then
               cmd.CommandTimeout <- dc.CommandTimeout.Value
           for p in parameters do cmd.Parameters.Add p |> ignore
           // ignore any generated projection and just expect a single integer back
           if con.State <> ConnectionState.Open then
                do! con.OpenAsync() 
           if (con.State <> ConnectionState.Open) then // Just ensure, as not all the providers seems to work so great with OpenAsync.
                if (con.State <> ConnectionState.Closed) && provider.CloseConnectionAfterQuery then con.Close()
                con.Open()
           let! executed = cmd.ExecuteScalarAsync()
           if provider.CloseConnectionAfterQuery then con.Close() //else get 'COM object that has been separated from its underlying RCW cannot be used.'
           return executed
       }

    let executeDeleteQueryAsync (dc:ISqlDataContext) (provider:ISqlProvider) sqlExp ti =
       // Not too complex clauses please...
       // No "AS" command allowed for basetable. Little visitor-pattern to modify base-alias name.
       let modifyAlias (sqlxp:SqlExp) =
           let rec modifyAlias' (sqlx:SqlExp) =
               match sqlx with
               | BaseTable (alias,table) when (alias = "" || alias = table.Name || alias = table.FullName ) -> sqlx //ok
               | BaseTable (_,table) -> BaseTable (table.Name,table)
               | FilterClause(a,rest) -> FilterClause(a,modifyAlias' rest)
               | AggregateOp(a,c,rest) -> AggregateOp(a,c,modifyAlias' rest)
               | ForUpdate _ -> failwith "A delete can't take a query locked with Seq.lockForUpdate: the delete locks the rows it removes."
               | _ -> failwithf "Unsupported delete-clause. Only simple single-table deletion where-clauses supported. You had parameters: %O" sqlx
           modifyAlias' sqlxp
       task {

           let sqlExp = modifyAlias sqlExp
           use con = provider.CreateConnection dc.ConnectionString :?> DbConnection
           do! con.OpenAsync()
           let (query,parameters,_,_) = QueryExpressionTransformer.convertExpression sqlExp ti con provider true true
           Common.QueryEvents.PublishSqlQuery con.ConnectionString query parameters
           use cmd = provider.CreateCommand(con,query) :?> DbCommand
           if dc.CommandTimeout.IsSome then
               cmd.CommandTimeout <- dc.CommandTimeout.Value
           for p in parameters do cmd.Parameters.Add p |> ignore
           // DELETE produces no result set, so the affected row count is the result
           if con.State <> ConnectionState.Open then
                do! con.OpenAsync()
           if (con.State <> ConnectionState.Open) then // Just ensure, as not all the providers seems to work so great with OpenAsync.
                if (con.State <> ConnectionState.Closed) && provider.CloseConnectionAfterQuery then con.Close()
                con.Open()
           let! executed = cmd.ExecuteNonQueryAsync()
           if provider.CloseConnectionAfterQuery then con.Close() //else get 'COM object that has been separated from its underlying RCW cannot be used.'
           return box executed
       }

    type [<Struct>]SqlWhereType = NormalWhere | HavingWhere
    type SqlQueryable<'T>(dc:ISqlDataContext,provider,sqlQuery,tupleIndex) =
        let mutable asyncModePreEvaluated :ConcurrentStack<_> option = None
        static member Create(table,conString,provider) =
            SqlQueryable<'T>(conString,provider,BaseTable("",table),ResizeArray<_>()) :> IQueryable<'T>
        interface ISqlQueryable
        interface IQueryable<'T>
        interface IQueryable with
            member __.Provider = SqlQueryProvider.Provider
            member x.Expression =  Expression.Constant(x,typeof<IQueryable<'T>>) :> Expression
            member __.ElementType = typeof<'T>
        interface seq<'T> with
             member __.GetEnumerator() =
                if asyncModePreEvaluated.IsNone then (Seq.cast<'T> (executeQuery dc provider sqlQuery tupleIndex)).GetEnumerator()
                else
                match asyncModePreEvaluated.Value.TryPop() with
                | false, _ -> (Seq.cast<'T> (executeQuery dc provider sqlQuery tupleIndex)).GetEnumerator()
                | true, res -> (Seq.cast<'T> res).GetEnumerator()
        interface IEnumerable with
             member x.GetEnumerator() = (x :> seq<'T>).GetEnumerator() :> IEnumerator
        interface IWithDataContext with
             member __.DataContext = dc
        interface IWithSqlService with
             member __.DataContext = dc
             member __.SqlExpression = sqlQuery
             member __.TupleIndex = tupleIndex
             member __.Provider = provider
        interface IAsyncEnumerable with
             member __.EvaluateQuery() = 
                task {
                    let! executeSql = executeQueryAsync dc provider sqlQuery tupleIndex
                    match asyncModePreEvaluated with
                    | Some x -> ()
                    | None -> asyncModePreEvaluated <- Some (ConcurrentStack<_>())
                    asyncModePreEvaluated.Value.Push executeSql 
                    return ()
                }
        interface IAsyncEnumerable<'T> with
             member __.GetAsyncEnumerator() =
                task {
                    let! executeSql = executeQueryAsync dc provider sqlQuery tupleIndex
                    return (Seq.cast<'T> (executeSql)).GetEnumerator()
                }
    
    and SqlOrderedQueryable<'T>(dc:ISqlDataContext,provider,sqlQuery,tupleIndex) =
        let mutable asyncModePreEvaluated :ConcurrentStack<_> option = None
        static member Create(table,conString,provider) =
            SqlOrderedQueryable<'T>(conString,provider,BaseTable("",table),ResizeArray<_>()) :> IQueryable<'T>
        interface ISqlQueryable
        interface IOrderedQueryable<'T>
        interface IQueryable<'T>
        interface IQueryable with
            member __.Provider = SqlQueryProvider.Provider
            member x.Expression =  Expression.Constant(x,typeof<IOrderedQueryable<'T>>) :> Expression
            member __.ElementType = typeof<'T>
        interface seq<'T> with
             member __.GetEnumerator() =
                if asyncModePreEvaluated.IsNone then (Seq.cast<'T> (executeQuery dc provider sqlQuery tupleIndex)).GetEnumerator()
                else
                match asyncModePreEvaluated.Value.TryPop() with
                | false, _ -> (Seq.cast<'T> (executeQuery dc provider sqlQuery tupleIndex)).GetEnumerator()
                | true, res -> (Seq.cast<'T> res).GetEnumerator()
        interface IEnumerable with
             member x.GetEnumerator() = (x :> seq<'T>).GetEnumerator() :> IEnumerator
        interface IWithDataContext with
            member __.DataContext = dc
        interface IWithSqlService with
             member __.DataContext = dc
             member __.SqlExpression = sqlQuery
             member __.TupleIndex = tupleIndex
             member __.Provider = provider
        interface IAsyncEnumerable with
             member __.EvaluateQuery() = 
                task {
                    let! executeSql = executeQueryAsync dc provider sqlQuery tupleIndex
                    match asyncModePreEvaluated with
                    | Some x -> ()
                    | None -> asyncModePreEvaluated <- Some (ConcurrentStack<_>())
                    asyncModePreEvaluated.Value.Push executeSql 
                    return ()
                }
        interface IAsyncEnumerable<'T> with
             member __.GetAsyncEnumerator() =
                task {
                    let! executeSql = executeQueryAsync dc provider sqlQuery tupleIndex
                    return (Seq.cast<'T> (executeSql)).GetEnumerator()
                }

    /// Structure to make it easier to return IGrouping from GroupBy
    and SqlGroupingQueryable<'TKey, 'TEntity>(dc:ISqlDataContext,provider,sqlQuery,tupleIndex) =
        let mutable asyncModePreEvaluated :ConcurrentStack<_> option = None
        static member Create(table,conString,provider) =
            let res = SqlGroupingQueryable<'TKey, 'TEntity>(conString,provider,BaseTable("",table),ResizeArray<_>())
            res :> IQueryable<IGrouping<'TKey, 'TEntity>>
        interface ISqlQueryable
        interface IQueryable<IGrouping<'TKey, 'TEntity>>
        interface IQueryable with
            member __.Provider = 
                SqlQueryProvider.Provider
            member x.Expression =  
                Expression.Constant(x,typeof<SqlGroupingQueryable<'TKey, 'TEntity>>) :> Expression
            member __.ElementType = 
                typeof<IGrouping<'TKey, 'TEntity>>
        interface seq<IGrouping<'TKey, 'TEntity>> with
             member __.GetEnumerator() =
                if asyncModePreEvaluated.IsNone then
                    executeQuery dc provider sqlQuery tupleIndex
                        |> Seq.cast<IGrouping<'TKey, 'TEntity>>
                        |> fun res -> res.GetEnumerator()
                else
                match asyncModePreEvaluated.Value.TryPop() with
                | false, _ -> 
                    executeQuery dc provider sqlQuery tupleIndex
                        |> Seq.cast<IGrouping<'TKey, 'TEntity>>
                        |> fun res -> res.GetEnumerator()
                | true, res -> (Seq.cast<IGrouping<'TKey, 'TEntity>> res).GetEnumerator()
        interface IEnumerable with
             member x.GetEnumerator() = 
                let itms = (x :> seq<IGrouping<'TKey, 'TEntity>>)
                itms.GetEnumerator() :> IEnumerator
        interface IWithDataContext with
             member __.DataContext = dc
        interface IWithSqlService with
             member __.DataContext = dc
             member __.SqlExpression = sqlQuery
             member __.TupleIndex = tupleIndex
             member __.Provider = provider
        interface IAsyncEnumerable with
             member __.EvaluateQuery() = 
                task {
                    let! executeSql = executeQueryAsync dc provider sqlQuery tupleIndex
                    match asyncModePreEvaluated with
                    | Some x -> ()
                    | None -> asyncModePreEvaluated <- Some (ConcurrentStack<_>())
                    asyncModePreEvaluated.Value.Push executeSql 
                    return ()
                }
        interface IAsyncEnumerable<IGrouping<'TKey, 'TEntity>> with
             member __.GetAsyncEnumerator() =
                task {
                    let! executeSql = executeQueryAsync dc provider sqlQuery tupleIndex
                    let toseq = executeSql |> Seq.cast<IGrouping<'TKey, 'TEntity>>
                    return toseq.GetEnumerator()
                }
    and SqlQueryProvider() =
         static member val Provider =

             let rec parseWhere (meth:Reflection.MethodInfo) (source:IWithSqlService) (qual:Expression) =
             
                let isHaving = source.SqlExpression.hasGroupBy().IsSome
                // if same query contains multiple subqueries, the parameter names in those should be different.
                let mutable nestCount = 0

                let (|KnownTemporaryVariable|_|) (exp:Expression) =
                    if exp.Type.Name <> "Boolean" then None
                    else
                    let rec composeLambdas (traversable:Expression) sqlExprProj =

                        // Detect a LINQ-"helper" and unwrap it
                        // There are two types of nesting-generation: into-keyword and let-keyword.
                        // Let creates anonymous tuple of Item1 Item2 where into hides the previous tree.
                        // We have to merge exp + qual expressions
                        match traversable, sqlExprProj with
                        | :? LambdaExpression as le,
                                Projection(MethodCall(None, MethodWithName("Select"), [a ; OptionalQuote(Lambda([pe], nexp) as lambda1)]),innerProj)
                                when le.Parameters.Count = 1 && Type.(=)(nexp.Type, le.Parameters.[0].Type) ->

                            let visitor =
                                { new ExpressionVisitor() with
                                    member __.VisitParameter _ = nexp
                                    member __.VisitLambda x =
                                        //let exType = x.GetType()
                                        //if  exType.IsGenericType
                                        //    && exType.GetGenericTypeDefinition() = typeof<Expression<obj>>.GetGenericTypeDefinition()
                                        //    && exType.GenericTypeArguments.[0].IsSubclassOf typeof<Delegate> then
                                        //    let visitedBody = base.Visit x.Body
                                        //    Expression.Lambda(x.GetType().GenericTypeArguments.[0],visitedBody, pe)
                                        //else
                                            let visitedBody = base.Visit x.Body
                                            Expression.Lambda(visitedBody, pe) :> Expression
                                    }
                            let visited = visitor.Visit traversable
                            let opt = ExpressionOptimizer.visit visited

                            if Type.(=)(pe.Type, typeof<SqlEntity>) then

                                Some opt
                            else
                                composeLambdas opt innerProj
                        | _ -> None
                    composeLambdas qual source.SqlExpression

                let (|Condition|_|) exp =
                    // IMPORTANT : for now it is always assumed that the table column being checked on the server side is on the left hand side of the condition expression.
                    match exp with
                    | SqlSpecialOpArrQueryable(ti,op,key,qry)
                    | SqlSpecialNegativeOpArrQueryable(ti,op,key,qry) ->

                        let svc = (qry :?> IWithSqlService)
                        refuseLockedSubquery svc

                        use con = svc.Provider.CreateConnection svc.DataContext.ConnectionString
                        // IN / NOT IN takes one column, as the database computes it
                        let (query,parameters,projector,baseTable) = QueryExpressionTransformer.convertExpressionWith true svc.SqlExpression svc.TupleIndex con svc.Provider false true

                        let ``nested param names`` = $"@param{abs(query.GetHashCode())}{nestCount}nested"
                        nestCount <- nestCount + 1

                        let subquery, modified = renameNestedParameters ``nested param names`` query parameters

                        Some(ti,key,op,Some (box (subquery, modified)))
                    | SqlExistsClause(meth,op,src,qual)
                    | SqlNotExistsClause(meth,op,src,qual) ->

                        match qual with
                        | Lambda([ParamName sourceAlias],_) when sourceAlias <> "" && source.TupleIndex.Any(fun v -> v = sourceAlias) |> not ->
                            source.TupleIndex.Add sourceAlias
                        | _ -> ()

                        let innersrc = (src :?> IWithSqlService)
                        refuseLockedSubquery innersrc

                        // References to the outer query inside the predicate are positional (ItemN) against the
                        // OUTER tuple index. Resolve them to named aliases here: the inner query would otherwise
                        // resolve them against its own joins and silently correlate the wrong tables.
                        let qual =
                            match qual with
                            | :? LambdaExpression as lambda when lambda.Parameters.Count = 1 ->
                                let innerParam = lambda.Parameters.[0]
                                let innerAliases =
                                    let rec collect exp =
                                        match exp with
                                        | BaseTable(a,_) -> [a]
                                        | SelectMany(a,b,_,rest) -> a :: b :: collect rest
                                        | FilterClause(_,rest) | HavingClause(_,rest) | Projection(_,rest)
                                        | Distinct rest | ForUpdate rest | OrderBy(_,_,_,rest) | Skip(_,rest) | Take(_,rest)
                                        | Union(_,_,rest) | Count rest | AggregateOp(_,_,rest) -> collect rest
                                    // a blank inner base-table alias will later be named after the predicate's parameter
                                    innerParam.Name :: collect innersrc.SqlExpression |> List.filter ((<>) "")
                                let checkCollision (alias:string) =
                                    if innerAliases |> List.exists(fun a -> String.Equals(a, alias, StringComparison.OrdinalIgnoreCase)) then
                                        failwithf "Subquery alias collision: the outer table alias '%s' is also used inside the subquery. Rename one of the query variables." alias
                                    alias
                                // same original parameter must map to the same replacement instance
                                let substitutions = Dictionary<Expression, ParameterExpression>(HashIdentity.Reference)
                                let substitute (key:Expression) (alias:string) =
                                    match substitutions.TryGetValue key with
                                    | true, p -> p
                                    | false, _ ->
                                        let p = Expression.Parameter(typeof<SqlEntity>, checkCollision alias)
                                        substitutions.[key] <- p
                                        p
                                let visitor =
                                    { new ExpressionVisitor() with
                                        member __.VisitMember m =
                                            match m.Expression with
                                            | :? ParameterExpression as p when
                                                    (not (obj.ReferenceEquals(p, innerParam))) &&
                                                    Type.(=)(m.Type, typeof<SqlEntity>) &&
                                                    m.Member.Name.StartsWith "Item" ->
                                                let alias = Utilities.resolveTuplePropertyName m.Member.Name source.TupleIndex
                                                if alias = m.Member.Name then
                                                    failwithf "Could not resolve the outer table reference '%s' used inside a subquery." m.Member.Name
                                                substitute (m :> Expression) alias :> Expression
                                            | _ -> base.VisitMember m
                                        member __.VisitParameter p =
                                            if (not (obj.ReferenceEquals(p, innerParam))) && Type.(=)(p.Type, typeof<SqlEntity>) && (not (isNull p.Name)) then
                                                substitute (p :> Expression) p.Name :> Expression
                                            else upcast p }
                                visitor.Visit qual
                            | _ -> qual

                        source.TupleIndex |> Seq.filter(innersrc.TupleIndex.Contains >> not) |> Seq.iter innersrc.TupleIndex.Add
                        let qry = parseWhere meth innersrc qual :> IQueryable
                        let svc = (qry :?> IWithSqlService)
                        use con = svc.Provider.CreateConnection svc.DataContext.ConnectionString

                        let (query,parameters,projector,baseTable) = QueryExpressionTransformer.convertExpression svc.SqlExpression svc.TupleIndex con svc.Provider false true

                        let ``nested param names`` = $"@param{abs(query.GetHashCode())}{nestCount}nested"
                        nestCount <- nestCount + 1

                        let subquery, modified = renameNestedParameters ``nested param names`` query parameters

                        Some("",KeyColumn(""),op,Some (box (subquery, modified)))
                    | SimpleCondition ((ti,key,op,c) as x) -> 
                        match c with
                        | None -> Some x
                        | Some t when (t :? (string*SqlColumnType)) ->
                            let ti2, col = t :?> string*SqlColumnType
                            let alias2 = 
                                if ti2.StartsWith "Item" then resolveTuplePropertyName ti2 source.TupleIndex
                                else ti2
                            Some(ti,key,op,Some(box (alias2,col)))
                        | Some _ -> Some x
                    | _ -> None

                let rec filterExpression (exp:Expression)  =
                    let extendFilter conditions nextFilter =
                        match exp with
                        | AndAlso(_) -> And(conditions,nextFilter)
                        | OrElse(_) -> Or(conditions,nextFilter)
                        | _ -> failwith ("Filter problem: " + exp.ToString())
                    match exp with
                    | AndAlsoOrElse(AndAlsoOrElse(_) as left, (AndAlsoOrElse(_) as right)) ->
                        extendFilter [] (Some [filterExpression left; filterExpression right])
                    | AndAlsoOrElse(AndAlsoOrElse(_) as left,Condition(c))  ->
                        extendFilter [c] (Some [filterExpression left])
                    | AndAlsoOrElse(Condition(c),(AndAlsoOrElse(_) as right))  ->
                        extendFilter [c] (Some [filterExpression right])
                    | AndAlsoOrElse(Condition(c1) as cc1 ,Condition(c2)) as cc2 ->
                        if cc1 = cc2 then extendFilter [c1] None
                        else extendFilter [c1;c2] None
                    | Condition(cond) ->
                        Condition.And([cond],None)

                    // Support for simple boolean expressions:
                    | AndAlso(Bool(b), x) | AndAlso(x, Bool(b)) when b -> filterExpression x
                    | OrElse(Bool(b), x) | OrElse(x, Bool(b)) when not b -> filterExpression x
                    | Bool(b) when b -> Condition.ConstantTrue
                    | Bool(b) when not b -> Condition.ConstantFalse
                    | KnownTemporaryVariable(Lambda(_,Condition(cond))) ->
                        Condition.And([cond],None)
                    | _ -> 
                        failwith ("Unsupported expression. Ensure all server-side objects won't have any .NET-operators/methods that can't be converted to SQL. The In and Not In operators only support the inline array syntax. " + exp.ToString())

                match qual with
                | Lambda([name],ex) ->
                    // name here will either be the alias the user entered in the where clause if no joining / select many has happened before this
                    // otherwise, it will be the compiler-generated alias eg _arg2.  this might be the first method called in which case set the
                    // base entity alias to this name.
                    let ex = ExpressionOptimizer.visit ex
                    let filter = filterExpression ex
                    let sqlExpression =
                        match source.SqlExpression with
                        | BaseTable(alias,entity) when alias = "" ->
                            // special case here as above - this is the first call so replace the top of the tree here with the current base entity alias and the filter
                            FilterClause(filter,BaseTable(name.Name,entity))
                        | current ->
                            if isHaving then HavingClause(filter,current)
                            else FilterClause(filter,current)

                    let ty = typeof<SqlQueryable<'T>>
                    Activator.CreateInstance(ty, [| source.DataContext |> box; source.Provider; sqlExpression; source.TupleIndex |]) :?> IQueryable<'T>
                    
                | _ -> failwith "only support lambdas in a where"




             let parseGroupBy (meth:Reflection.MethodInfo) (source:IWithSqlService) sourceAlias destAlias (lambdas: LambdaExpression list) (exp:Expression) (sourceTi:string)=
                let sAlias, sourceEntity =

                    match source.SqlExpression with
                    | BaseTable(alias,sourceEntity)
                    | FilterClause(_, BaseTable(alias,sourceEntity)) ->
                        sourceAlias, sourceEntity
                    | FilterClause(_, SelectMany(a1, a2,CrossJoin _,sqlExp))
                    | FilterClause(_, SelectMany(a1, a2,LinkQuery _,sqlExp))
                    | SelectMany(a1, a2,CrossJoin _,sqlExp)
                    | SelectMany(a1, a2,LinkQuery _,sqlExp)  ->
                        //let sourceAlias = if sourceTi <> "" then Utilities.resolveTuplePropertyName sourceTi source.TupleIndex else sourceAlias
                        //if source.TupleIndex.Any(fun v -> v = sourceAlias) |> not then source.TupleIndex.Add(sourceAlias)

                        match sqlExp with
                        | BaseTable(alias,sourceEntity)
                        | FilterClause(_, BaseTable(alias,sourceEntity)) when alias = a1 -> a1, sourceEntity
                        | BaseTable(alias,sourceEntity)
                        | FilterClause(_, BaseTable(alias,sourceEntity)) when alias = a2 -> a2, sourceEntity
                        | FilterClause(_, SelectMany(a3, a4,CrossJoin _,sqlExp2))
                        | FilterClause(_, SelectMany(a3, a4,LinkQuery _,sqlExp2))
                        | SelectMany(a3, a4,CrossJoin _,sqlExp2)
                        | SelectMany(a3, a4,LinkQuery _,sqlExp2)  ->
                            match sqlExp2 with
                            | BaseTable(alias,sourceEntity)
                            | FilterClause(_, BaseTable(alias,sourceEntity)) when alias = a3 -> alias, sourceEntity
                            | BaseTable(alias,sourceEntity)
                            | FilterClause(_, BaseTable(alias,sourceEntity)) when alias = a4 -> alias, sourceEntity
                            | _ -> failwithf "Grouping over multiple tables is not supported yet (%A)." source.SqlExpression
                        | _ -> failwithf "Grouping over multiple tables is not supported yet (%A)." source.SqlExpression
                    | _ -> failwithf "Unexpected groupby entity expression (%A)." source.SqlExpression

                let getAlias ti =
                        match ti, source.SqlExpression with
                        | "", _ when source.SqlExpression.HasAutoTupled() -> sAlias
                        | "", FilterClause(alias,sourceEntity) -> sAlias
                        | "", _ -> ""
                        | _ -> resolveTuplePropertyName ti source.TupleIndex

                let keycols =
                    match exp with
                    | SqlColumnGet(sourceTi,sourceKey,_) -> [getAlias sourceTi, sourceKey]
                    | OptionalFSharpOptionValue(NewExpr(cons, args))
                            when (cons.DeclaringType.Name.StartsWith("Tuple") || cons.DeclaringType.Name.StartsWith("AnonymousObject")) ->
                        // Every tuple item becomes one key column, in order: the key tuple is rebuilt from them.
                        let keyItem = function
                            | SqlColumnGet(ti,key,_) -> Some (getAlias ti, key)
                            | SimpleCondition (ti,key,op,None) ->
                                let al = getAlias ti
                                let cond = And ([al, key, op, None], None)
                                Some (al, CanonicalOperation(CaseSqlPlain(cond, 1, 0), KeyColumn "Key"))
                            | _ -> None
                        let items = args |> List.map(fun a -> a, keyItem a)
                        if items |> List.forall (snd >> Option.isNone) then []
                        else
                            items |> List.map(function
                                | _, Some col -> col
                                | item, None -> raise (NotSupportedException $"groupBy: the key item '{item}' is not supported. A group key item must be a column or a column test without a value such as x.IsSome or x.IsNone."))
                    | SimpleCondition ((ti,key,op,None) as x) -> // Because you can do in F# but not in SQL: GroupBy (x.IsSome)
                        let al = getAlias sourceTi
                        let cond = And ([ti, key, op,None], None)
                        let cop = CaseSqlPlain(cond, 1, 0)
                        [al, CanonicalOperation(cop, KeyColumn "Key")]
                    | _ -> []

                let data =  {
                    PrimaryTable = sourceEntity
                    KeyColumns = keycols
                    AggregateColumns = [] // Aggregates will be populated later: [CountOp,alias,"City"]
                    Projection = None //lambda2 ?
                }

                let ty =
                    match lambdas with
                    | [x] -> typedefof<SqlGroupingQueryable<_,_>>.MakeGenericType(lambdas.[0].ReturnType,  meth.GetGenericArguments().[0])
                    | [x1;x2] -> typedefof<SqlGroupingQueryable<_,_>>.MakeGenericType(lambdas.[0].ReturnType, lambdas.[1].ReturnType)
                    | _ -> failwith "Unknown grouping lambdas"

                ty, data, sAlias


             // F#'s `leftOuterJoin x in src on (..) into g` lowers to a GroupJoin whose result
             // selector wraps the group in `g.DefaultIfEmpty()` (followed by a SelectMany over the
             // same). The presence of DefaultIfEmpty in the join's result selector is what marks it
             // as a LEFT OUTER JOIN whose unmatched rows are nulled - a plain inner join never has it.
             // Only the LINQ operator counts: a same-named method on some user type must not
             // accidentally turn an inner join into a left outer join.
             let isLinqDefaultIfEmpty (m:Reflection.MethodInfo) =
                m.Name = "DefaultIfEmpty"
                && (Type.(=)(m.DeclaringType, typeof<System.Linq.Enumerable>) || Type.(=)(m.DeclaringType, typeof<System.Linq.Queryable>))
             let rec containsDefaultIfEmpty (e:Expression) =
                if isNull e then false else
                match e with
                | :? LambdaExpression as l -> containsDefaultIfEmpty l.Body
                | :? UnaryExpression as u -> containsDefaultIfEmpty u.Operand
                | :? NewExpression as n -> n.Arguments |> Seq.exists containsDefaultIfEmpty
                | :? MemberExpression as me -> containsDefaultIfEmpty me.Expression
                | :? MethodCallExpression as m ->
                    isLinqDefaultIfEmpty m.Method
                    || (not(isNull m.Object) && containsDefaultIfEmpty m.Object)
                    || (m.Arguments |> Seq.exists containsDefaultIfEmpty)
                | _ -> false

             // A GroupJoin's group parameter may only be passed through raw, to be flattened by a
             // following `for x in g` / `for x in g.DefaultIfEmpty()` (which is what turns the
             // GroupJoin into a flat join). Any other use - g.Count(), g.Sum(...), a nested query
             // over g - cannot be modelled as a flat join and would otherwise be silently dropped
             // by the later projection handling, returning wrong results.
             let groupUsedAsValue (groupParam:ParameterExpression) (projection:Expression) =
                let rec mentions (e:Expression) =
                    if isNull e then false else
                    match e with
                    | :? ParameterExpression as pe -> Object.ReferenceEquals(pe, groupParam)
                    | :? LambdaExpression as l -> mentions l.Body
                    | :? UnaryExpression as u -> mentions u.Operand
                    | :? NewExpression as n -> n.Arguments |> Seq.exists mentions
                    | :? MemberExpression as me -> mentions me.Expression
                    | :? BinaryExpression as b -> mentions b.Left || mentions b.Right
                    | :? ConditionalExpression as c -> mentions c.Test || mentions c.IfTrue || mentions c.IfFalse
                    | :? MethodCallExpression as m ->
                        (not(isNull m.Object) && mentions m.Object) || (m.Arguments |> Seq.exists mentions)
                    | _ -> false
                let rec usedAsValue (e:Expression) =
                    if isNull e then false else
                    match e with
                    | :? ParameterExpression -> false // raw pass-through, flattened later
                    | :? LambdaExpression as l -> usedAsValue l.Body
                    | :? UnaryExpression as u -> usedAsValue u.Operand
                    | :? NewExpression as n -> n.Arguments |> Seq.exists usedAsValue
                    | :? MemberExpression as me -> usedAsValue me.Expression
                    | :? MethodCallExpression as m when isLinqDefaultIfEmpty m.Method ->
                        // g.DefaultIfEmpty() is the left-outer-join marker, not a group aggregate
                        m.Arguments |> Seq.exists usedAsValue
                    | :? MethodCallExpression as m ->
                        (not(isNull m.Object) && mentions m.Object) || (m.Arguments |> Seq.exists mentions)
                    | e -> mentions e
                usedAsValue projection

             // A groupJoin group that survives into a later Select can only have been flattened
             // (`for x in g` / `g.DefaultIfEmpty()`) - the join is already modelled as a flat join
             // by then. If the projection instead consumes the group as a value (g.Count(), g.Sum(),
             // a nested query over g), the aggregate has nothing to translate to and would surface
             // as a cryptic expression error; detect it and fail with a clear message instead.
             // The group is recognisable as a join-tuple (AnonymousObject) member of type
             // IEnumerable<SqlEntity>, which is not a type any other query construct produces.
             let groupConsumedAsValue (e:Expression) =
                let isJoinGroup (x:Expression) =
                    if isNull x then false else
                    match x with
                    | :? MemberExpression as me ->
                        Type.(=)(me.Type, typeof<System.Collections.Generic.IEnumerable<SqlEntity>>)
                        && not(isNull me.Member.DeclaringType) && me.Member.DeclaringType.Name.StartsWith "AnonymousObject"
                    | :? ParameterExpression as pe -> Type.(=)(pe.Type, typeof<System.Collections.Generic.IEnumerable<SqlEntity>>)
                    | _ -> false
                let rec walk (e:Expression) =
                    if isNull e then false else
                    match e with
                    | :? LambdaExpression as l -> walk l.Body
                    | :? UnaryExpression as u -> walk u.Operand
                    | :? NewExpression as n -> n.Arguments |> Seq.exists walk
                    | :? MemberExpression as me -> walk me.Expression
                    | :? BinaryExpression as b -> walk b.Left || walk b.Right
                    | :? ConditionalExpression as c -> walk c.Test || walk c.IfTrue || walk c.IfFalse
                    | :? MethodCallExpression as m ->
                        (not (isLinqDefaultIfEmpty m.Method)
                            && ((not(isNull m.Object) && isJoinGroup m.Object) || (m.Arguments |> Seq.exists isJoinGroup)))
                        || (not(isNull m.Object) && walk m.Object)
                        || (m.Arguments |> Seq.exists walk)
                    | _ -> false
                walk e

             // The group of a join: a member of the join tuple, possibly as g.AsQueryable()
             let rec (|JoinGroup|_|) (e:Expression) =
                match e with
                | PropertyGet(Some(ParamName _), p) when Type.(=)(p.PropertyType, typeof<System.Collections.Generic.IEnumerable<SqlEntity>>) -> Some p.Name
                | MethodCall(None, (MethodWithName "AsQueryable"), [JoinGroup name]) -> Some name
                | _ -> None

             // A join's source that is a flattened group. A key on the key selector's own parameter is then
             // a column of the group's table, whatever the item is named in the `for`.
             let (|FlattenedGroup|_|) (e:Expression) =
                match e with
                | JoinGroup name
                | MethodCall(None, (MethodWithName "DefaultIfEmpty"), [JoinGroup name]) -> Some name
                | _ -> None

             // `groupJoin ... into g` + `for x in g.DefaultIfEmpty()`: the DefaultIfEmpty is in the SelectMany
             // that flattens the group, so the join is already in the tree as an inner join. Make it the
             // left outer join a `leftOuterJoin ... into g` is from the start.
             let flattenGroupAsLeftOuter (groupAlias:string) (exp:SqlExp) =
                let rec tryFindJoin = function
                    | SelectMany(_, dest, LinkQuery data, _) when dest = groupAlias -> Some data
                    | BaseTable _ -> None
                    | SelectMany(_,_,_,rest) | FilterClause(_,rest) | HavingClause(_,rest) | Projection(_,rest)
                    | Distinct rest | ForUpdate rest | OrderBy(_,_,_,rest) | Union(_,_,rest)
                    | Skip(_,rest) | Take(_,rest) | Count rest | AggregateOp(_,_,rest) -> tryFindJoin rest
                let rec filtersGroup = function
                    | And(xs, rest) | Or(xs, rest) ->
                        (xs |> List.exists(fun (al,_,_,_) -> al = groupAlias)) || (rest |> Option.exists (List.exists filtersGroup))
                    | _ -> false
                let rec mark = function
                    | SelectMany(from, dest, LinkQuery data, rest) when dest = groupAlias ->
                        SelectMany(from, dest, LinkQuery { data with OuterJoin = true; IsNullableOuter = true }, rest)
                    | FilterClause(c, _) when filtersGroup c ->
                        // The group's columns can't be used before it is flattened, so this filter comes from the
                        // join destination. In the outer WHERE it would drop the unmatched rows.
                        failwith "A filtered sub-query is not supported as a left-join destination (groupJoin with DefaultIfEmpty)."
                    | BaseTable b -> BaseTable b
                    | SelectMany(from, dest, data, rest) -> SelectMany(from, dest, data, mark rest)
                    | FilterClause(c, rest) -> FilterClause(c, mark rest)
                    | HavingClause(c, rest) -> HavingClause(c, mark rest)
                    | Projection(p, rest) -> Projection(p, mark rest)
                    | Distinct rest -> Distinct(mark rest)
                    | ForUpdate rest -> ForUpdate(mark rest)
                    | OrderBy(al, col, asc, rest) -> OrderBy(al, col, asc, mark rest)
                    | Union(u, render, rest) -> Union(u, render, mark rest)
                    | Skip(n, rest) -> Skip(n, mark rest)
                    | Take(n, rest) -> Take(n, mark rest)
                    | Count rest -> Count(mark rest)
                    | AggregateOp(al, col, rest) -> AggregateOp(al, col, mark rest)
                match tryFindJoin exp with
                | Some data when data.IsNullableOuter -> exp // leftOuterJoin
                | Some _ -> mark exp
                | None -> failwith "DefaultIfEmpty: the join of the group was not found, so it can't be a left outer join."

             // multiple SelectMany calls in sequence are represented in the same expression tree which must be parsed recursively (and joins too!)
             let rec processSelectManys (toAlias:string) (inExp:Expression) (outExp:SqlExp) (projectionParams : ParameterExpression list) (source:IWithSqlService) =
                match inExp with
                | MethodCall(None, (MethodWithName "SelectMany"), [ createRelated ; OptionalQuote (Lambda([_], inner)); OptionalQuote (Lambda(projectionParams,_)) ]) ->
                    let outExp = processSelectManys projectionParams.[0].Name createRelated outExp projectionParams source
                    processSelectManys projectionParams.[1].Name inner outExp projectionParams source
            //                            | MethodCall(None, (MethodWithName "GroupBy" | MethodWithName "GroupJoin" as meth),
            //                                                    [createRelated
            //                                                     ConvertOrTypeAs(MethodCall(Some(Lambda(_,MethodCall(_,MethodWithName "CreateEntities",[String destEntity]))),(MethodWithName "Invoke"),_))
            //                                                     OptionalQuote (Lambda([ParamName sourceAlias], exp) as lambda1)
            //                                                     OptionalQuote (Lambda(_,_))])
            //                            | MethodCall(None, (MethodWithName "GroupBy" | MethodWithName "GroupJoin" as meth),
            //                                                    [createRelated
            //                                                     ConvertOrTypeAs(MethodCall(_, (MethodWithName "CreateEntities"), [String destEntity] ))
            //                                                     OptionalQuote (Lambda([ParamName sourceAlias], exp) as lambda1)
            //                                                     OptionalQuote (Lambda(_,_))]) 
            //                            | MethodCall(None, (MethodWithName "GroupBy" | MethodWithName "GroupJoin" as meth),
            //                                                    [createRelated
            //                                                     ConvertOrTypeAs(MethodCall(Some(Lambda(_,MethodCall(_,MethodWithName "CreateEntities",[String destEntity]))),(MethodWithName "Invoke"),_))
            //                                                     OptionalQuote (Lambda([ParamName sourceAlias], exp) as lambda1)])
                | MethodCall(None, (MethodWithName "GroupBy" | MethodWithName "GroupJoin" as meth),
                                        [createRelated
                                         ConvertOrTypeAs(MethodCall(_, (MethodWithName "CreateEntities"), [String destEntity] ))
                                         OptionalQuote (Lambda([ParamName sourceAlias], exp) as lambda1)]) ->

                    let lambda = lambda1 :?> LambdaExpression
                    let outExp = processSelectManys projectionParams.[0].Name createRelated outExp projectionParams source
                    let ty, data, sourceEntityName = parseGroupBy meth source sourceAlias destEntity [lambda] exp ""
                    SelectMany(sourceEntityName,destEntity,GroupQuery(data), outExp)
                | MethodCall(None, (MethodWithName "Join" | MethodWithName "GroupJoin" as meth),
                                        [createRelated
                                         OptionalOuterJoin(isOuter, ConvertOrTypeAs(MethodCall(Some(Lambda(_,MethodCall(_,MethodWithName "CreateEntities",[String destEntity]))),(MethodWithName "Invoke"),_)))
                                         OptionalQuote (Lambda([ParamName sourceAlias],SqlColumnGet(sourceTi,sourceKey,_)))
                                         OptionalQuote (Lambda([ParamName destAlias],SqlColumnGet(_,destKey,_)))
                                         OptionalQuote (Lambda(projectionParams,_) as projLambda)])
                | MethodCall(None, (MethodWithName "Join" | MethodWithName "GroupJoin" as meth),
                                        [createRelated
                                         OptionalOuterJoin(isOuter, ConvertOrTypeAs(MethodCall(_, (MethodWithName "CreateEntities"), [String destEntity] )))
                                         OptionalQuote (Lambda([ParamName sourceAlias],SqlColumnGet(sourceTi,sourceKey,_)))
                                         OptionalQuote (Lambda([ParamName destAlias],SqlColumnGet(_,destKey,_)))
                                         OptionalQuote (Lambda(projectionParams,_) as projLambda)]) ->
                    let sourceTi,sourceKey =
                        match sourceKey, source.SqlExpression with
                        | GroupColumn(KeyOp "", KeyColumn "Key"), SelectMany(_,_,GroupQuery g,_) when (g.KeyColumns.Length = 1) ->
                            g.KeyColumns.[0]
                        | _ -> sourceTi, sourceKey
                    // this case happens when the select many also includes one or more joins in the same tree.
                    // in this situation, the first agrument will either be an additional nested join method call,
                    // or finally it will be the call to _CreatedRelated which is handled recursively in the next case
                    let outExp = processSelectManys projectionParams.[0].Name createRelated outExp projectionParams source
                    // A nested GroupJoin whose result selector uses DefaultIfEmpty is a chained leftOuterJoin.
                    let isLeftOuter = meth.Name = "GroupJoin" && containsDefaultIfEmpty projLambda
                    if meth.Name = "GroupJoin" && not isLeftOuter && projectionParams.Length = 2 && groupUsedAsValue projectionParams.[1] projLambda then
                        failwith "groupJoin: aggregating or querying the join group is not supported. Flatten the group with `for x in g do` (inner join semantics), use `leftOuterJoin ... into g` with `for x in g.DefaultIfEmpty()`, or use groupBy for aggregates."
                    let sourceAlias =
                        match createRelated with
                        | FlattenedGroup groupName when sourceTi = "" || sourceTi = sourceAlias ->
                            Utilities.resolveTuplePropertyName groupName source.TupleIndex
                        | _ -> if sourceTi <> "" then Utilities.resolveTuplePropertyName sourceTi source.TupleIndex else sourceAlias
                    if source.TupleIndex.Any(fun v -> v = sourceAlias) |> not then source.TupleIndex.Add sourceAlias
                    if source.TupleIndex.Any(fun v -> v = destAlias) |> not then source.TupleIndex.Add destAlias
                    // we don't actually have the "foreign" table name here in a join as that information is "lost" further up the expression tree.
                    // it's ok though because it can always be resolved later after the whole expression tree has been evaluated
                    let data = { PrimaryKey = [destKey]; PrimaryTable = Table.FromFullName destEntity; ForeignKey = [sourceKey];
                                    ForeignTable = {Schema="";Name="";Type=""};
                                    OuterJoin = isOuter || isLeftOuter; IsNullableOuter = isLeftOuter; RelDirection = RelationshipDirection.Parents }
                    SelectMany(sourceAlias,destAlias,LinkQuery(data),outExp)
                | OptionalOuterJoin(outerJoin,MethodCall(Some _,(MethodWithName "CreateRelated"), [param; _; String pe; String pk; String fe; String fk; RelDirection dir;])) ->
                                
                    let parseKey itm =
                        SqlColumnType.KeyColumn itm
                    let fromAlias =
                        match param with
                        | ParamName x -> x
                        | PropertyGet(_,p) -> Utilities.resolveTuplePropertyName p.Name source.TupleIndex
                        | _ -> failwith "unsupported parameter expression in CreatedRelated method call"
                    let data = { PrimaryKey = [parseKey pk]; PrimaryTable = Table.FromFullName pe; ForeignKey = [parseKey fk]; ForeignTable = Table.FromFullName fe; OuterJoin = outerJoin; IsNullableOuter = false; RelDirection = dir  }
                    let sqlExpression =
                        match outExp with
                        | BaseTable(alias,entity) when alias = "" ->
                            // special case here as above - this is the first call so replace the top of the tree here with the current base entity alias and the select many
                            SelectMany(fromAlias,toAlias,LinkQuery(data),BaseTable(alias,entity))
                        | _ ->
                            SelectMany(fromAlias,toAlias,LinkQuery(data),outExp)
                    // add new aliases to the tuple index
                    if source.TupleIndex.Any(fun v -> v = fromAlias) |> not then source.TupleIndex.Add fromAlias
                    if source.TupleIndex.Any(fun v -> v = toAlias) |> not then  source.TupleIndex.Add toAlias
                    sqlExpression
                | MethodCall(None, (MethodWithName "Join" | MethodWithName "GroupJoin" as meth),
                                        [createRelated
                                         OptionalOuterJoin(isOuter, ConvertOrTypeAs(OptionalConvertOrTypeAs(MethodCall(Some(Lambda(_,MethodCall(_,MethodWithName "CreateEntities",[String destEntity]))),(MethodWithName "Invoke"),_))))
                                         OptionalQuote (Lambda([ParamName sourceAlias],TupleSqlColumnsGet(multisource)))
                                         OptionalQuote (Lambda([ParamName destAlias],TupleSqlColumnsGet(multidest)))
                                         OptionalQuote (Lambda(projectionParams,_) as projLambda)])
                | MethodCall(None, (MethodWithName "Join" | MethodWithName "GroupJoin" as meth),
                                        [createRelated
                                         OptionalOuterJoin(isOuter, ConvertOrTypeAs(OptionalConvertOrTypeAs(MethodCall(_, MethodWithName "CreateEntities",[String destEntity]))))
                                         OptionalQuote (Lambda([ParamName sourceAlias],TupleSqlColumnsGet(multisource)))
                                         OptionalQuote (Lambda([ParamName destAlias],TupleSqlColumnsGet(multidest)))
                                         OptionalQuote (Lambda(projectionParams,_) as projLambda)]) ->
                    let outExp = processSelectManys projectionParams.[0].Name createRelated outExp projectionParams source
                    let isLeftOuter = meth.Name = "GroupJoin" && containsDefaultIfEmpty projLambda
                    if meth.Name = "GroupJoin" && not isLeftOuter && projectionParams.Length = 2 && groupUsedAsValue projectionParams.[1] projLambda then
                        failwith "groupJoin: aggregating or querying the join group is not supported. Flatten the group with `for x in g do` (inner join semantics), use `leftOuterJoin ... into g` with `for x in g.DefaultIfEmpty()`, or use groupBy for aggregates."

                    let destKeys = multidest |> List.map(fun (_,destKey,_) -> destKey)
                    let aliashandlesSource =
                        multisource |> List.map(
                            fun (sourceTi,sourceKey,_) ->
                                let sourceAlias =
                                    match createRelated with
                                    | FlattenedGroup groupName when sourceTi = "" || sourceTi = sourceAlias -> Utilities.resolveTuplePropertyName groupName source.TupleIndex
                                    | _ when sourceTi <> "" -> Utilities.resolveTuplePropertyName sourceTi source.TupleIndex
                                    | _ -> sourceAlias
                                if source.TupleIndex.Any(fun v -> v = sourceAlias) |> not then source.TupleIndex.Add sourceAlias
                                if source.TupleIndex.Any(fun v -> v = destAlias) |> not then source.TupleIndex.Add destAlias
                                sourceAlias, sourceKey
                            )
                    let sourceAlias = match aliashandlesSource with [] -> sourceAlias | (alias,_)::t -> alias
                    let sourceKeys = aliashandlesSource |> List.map snd

                    let data = { PrimaryKey = destKeys; PrimaryTable = Table.FromFullName destEntity; ForeignKey = sourceKeys;
                                    ForeignTable = {Schema="";Name="";Type=""};
                                    OuterJoin = isOuter || isLeftOuter; IsNullableOuter = isLeftOuter; RelDirection = RelationshipDirection.Parents }
                    SelectMany(sourceAlias,destAlias,LinkQuery(data),outExp)
                | OptionalOuterJoin(isOuter, OptionalConvertOrTypeAs(MethodCall(Some(Lambda([_],MethodCall(_,MethodWithName "CreateEntities",[String destEntity]))),(MethodWithName "Invoke"),_))) 
                | OptionalOuterJoin(isOuter, OptionalConvertOrTypeAs(MethodCall(_, MethodWithName "CreateEntities",[String destEntity]))) ->
                    let sourceAlias =
                        if source.TupleIndex.Contains projectionParams.[0].Name then projectionParams.[0].Name
                        else
                        match source.SqlExpression with
                        | BaseTable(a, t) -> t.Name
                        | _ -> projectionParams.[0].Name
                    let table = Table.FromFullName destEntity
                    let destAlias = table.Name

                    if source.TupleIndex.Any(fun v -> v = sourceAlias) |> not then source.TupleIndex.Add sourceAlias
                    if source.TupleIndex.Any(fun v -> v = destAlias) |> not then source.TupleIndex.Add destAlias
                    SelectMany(sourceAlias,destAlias,CrossJoin(table.Name,table),outExp)
                | PropertyGet(Some(ParamName _), p) when Type.(=)(p.PropertyType, typeof<System.Collections.Generic.IEnumerable<SqlEntity>>) ->
                    // a groupJoin's group flattened by a following `for x in g`:
                    // the join itself already produced the flattened rows so this is structurally a no-op.
                    // the flattened item gets its own tuple slot, so the group's alias is duplicated to keep positions aligned.
                    let alias = Utilities.resolveTuplePropertyName p.Name source.TupleIndex
                    source.TupleIndex.Add alias
                    outExp
                | MethodCall(None, (MethodWithName "DefaultIfEmpty"), [JoinGroup groupName as group]) ->
                    // `for x in g.DefaultIfEmpty()`: the group's join is a LEFT OUTER JOIN, already so after a
                    // `leftOuterJoin ... into g`. The flattening is the same group no-op as `for x in g`.
                    let groupAlias = Utilities.resolveTuplePropertyName groupName source.TupleIndex
                    processSelectManys toAlias group (flattenGroupAsLeftOuter groupAlias outExp) projectionParams source
                | MethodCall(None, (MethodWithName "DefaultIfEmpty"), [innerExp]) ->
                    processSelectManys toAlias innerExp outExp projectionParams source
                | MethodCall(None, (MethodWithName "DefaultIfEmpty"), [_; _]) ->
                    failwith "DefaultIfEmpty with a custom default value is not supported in a leftOuterJoin query: the unmatched side is materialised as null (or None with UseOptionTypes). Use the parameterless DefaultIfEmpty()."
                | MethodCall(None, (MethodWithName "AsQueryable"), [innerExp]) ->
                    processSelectManys projectionParams.[0].Name innerExp outExp projectionParams source
                | MethodCall(None, (MethodWithName "Select"), [ createRelated; OptionalQuote (Lambda([ v1 ], _) as lambda) ]) as whole ->
                    let outExp = processSelectManys projectionParams.[0].Name createRelated outExp projectionParams source
                    Projection(whole,outExp)
                | _ -> failwith ("Unknown: " + inExp.ToString())

             // A join destination may be a separately defined sub-query. When it is just a (possibly
             // filtered) base table behind a trivial projection, it can be folded into the join:
             // the base table becomes the join target and the filters are hoisted into the outer query.
             let decomposeJoinDestination (dest:IWithSqlService) =
                // returns (alias, destEntity, isOuter, isNullableOuter, filters)
                let rec decompose exp (filters: Condition list) =
                    match exp with
                    | BaseTable(al,destEntity) -> Some(al, destEntity, false, false, List.rev filters)
                    | Projection(MethodCall(None, MethodWithName("Select"), [_ ; OptionalQuote (Lambda(_,MethodCall(None, (MethodWithName "leftJoin"),_)))]), BaseTable(al,destEntity)) -> Some(al, destEntity, true, false, List.rev filters)
                    | Projection(MethodCall(None, MethodWithName("Select"), [_; OptionalQuote (Lambda([ParamName p1], ParamName p2))]), rest) when p1 = p2 ->
                        decompose rest filters
                    | FilterClause(c, rest) -> decompose rest (c :: filters)
                    | ForUpdate _ -> failwith "Seq.lockForUpdate locks a whole query: lock the query the join is part of, not the table joined into it."
                    | _ -> None
                decompose dest.SqlExpression []

             /// Hoisted sub-query filters reference the sub-query's own alias: remap to the join alias.
             let remapConditionAliases (oldAlias: string) (newAlias: string) condition =
                let mapAlias al = if al = "" || al = oldAlias then newAlias else al
                let rec walk cond =
                    let mapItem (al, col, op, value) =
                        let value2 =
                            match value with
                            | Some (v: obj) when (v :? (string * SqlColumnType)) ->
                                let (a, c) = v :?> string * SqlColumnType
                                Some(box(mapAlias a, c))
                            | _ -> value
                        (mapAlias al, col, op, value2)
                    match cond with
                    | And(xs, rest) -> And(xs |> List.map mapItem, rest |> Option.map (List.map walk))
                    | Or(xs, rest) -> Or(xs |> List.map mapItem, rest |> Option.map (List.map walk))
                    | x -> x
                walk condition

             // Possible Linq method overrides are available here:
             // https://referencesource.microsoft.com/#System.Core/System/Linq/IQueryable.cs
             // https://msdn.microsoft.com/en-us/library/system.linq.enumerable_methods(v=vs.110).aspx
             { new System.Linq.IQueryProvider with
                member __.CreateQuery(e:Expression) : IQueryable = failwithf "CreateQuery, e = %A" e
                member __.CreateQuery<'T>(e:Expression) : IQueryable<'T> =
                    Common.QueryEvents.PublishExpression e
                    match e with
                    | MethodCall(None, (MethodWithName "Skip" as meth), [SourceWithQueryData source; Int amount]) ->
                        let ty = typeof<SqlQueryable<'T>>
                        Activator.CreateInstance(ty, [| source.DataContext |> box; source.Provider; Skip(amount,source.SqlExpression); source.TupleIndex |]) :?> IQueryable<_>

                    | MethodCall(None, (MethodWithName "Take" as meth), [SourceWithQueryData source; Int amount]) ->
                        let ty = typeof<SqlQueryable<'T>>
                        Activator.CreateInstance(ty, [| source.DataContext |> box; source.Provider; Take(amount,source.SqlExpression); source.TupleIndex |]) :?> IQueryable<'T>

                    | MethodCall(None, (MethodWithName "OrderBy" | MethodWithName "OrderByDescending" as meth), [SourceWithQueryData source; OptionalQuote (Lambda([ParamName param], OptionalConvertOrTypeAs (SqlColumnGet(entity,key,_)))) ]) ->
                        let alias =
                             match entity with
                             | "" when source.SqlExpression.HasAutoTupled() && source.TupleIndex.Contains param -> param
                             | "" -> ""
                             | _ -> Utilities.resolveTuplePropertyName entity source.TupleIndex
                        let ascending = meth.Name = "OrderBy"
                        let gb = source.SqlExpression.hasGroupBy()
                        let sqlExpression =
                               match source.SqlExpression, gb, key with
                               | BaseTable("",entity),_,_ -> OrderBy("",key,ascending,BaseTable(alias,entity))
                               | _, Some gbv, GroupColumn(KeyOp(""), _) -> 
                                    gbv |> snd |> List.fold(fun exprstate (al,itm) ->
                                        OrderBy(al,itm,ascending,exprstate)) source.SqlExpression
                               | _ ->  OrderBy(alias,key,ascending,source.SqlExpression)
                        let ty = typeof<SqlOrderedQueryable<'T>>
                        Activator.CreateInstance(ty, [| source.DataContext |> box; source.Provider; sqlExpression; source.TupleIndex |]) :?> IQueryable<'T>

                    | MethodCall(None, (MethodWithName "ThenBy" | MethodWithName "ThenByDescending" as meth), [SourceWithQueryData source; OptionalQuote (Lambda([ParamName param], OptionalConvertOrTypeAs (SqlColumnGet(entity,key,_)))) ]) ->
                        let alias =
                            match entity with
                            | "" when source.SqlExpression.HasAutoTupled() && source.TupleIndex.Contains param -> param
                            | "" -> ""
                            | _ -> Utilities.resolveTuplePropertyName entity source.TupleIndex
                        //let ty = typedefof<SqlOrderedQueryable<_>>.MakeGenericType(meth.GetGenericArguments().[0])
                        let ty = typeof<SqlOrderedQueryable<'T>>
                        let ascending = meth.Name = "ThenBy"
                        let gb = source.SqlExpression.hasGroupBy()
                        match source.SqlExpression with
                        | OrderBy _ ->
                            let sqlExpression =
                               match gb, key with
                               | Some gbv, GroupColumn(KeyOp(""), _) ->
                                        gbv |> snd |> List.fold(fun exprstate (al,itm) ->
                                            OrderBy(al,itm,ascending,exprstate)) source.SqlExpression
                               | _ -> OrderBy(alias,key,ascending,source.SqlExpression)

                            Activator.CreateInstance(ty, [| source.DataContext |> box; source.Provider; sqlExpression; source.TupleIndex |]) :?> IQueryable<'T>
                        | _ when source.SqlExpression.hasSortBy() ->  failwith (sprintf "'thenBy' operations must come immediately after a 'sortBy' operation in a query")
                        | _ -> // Then by alone works as OrderBy
                            let sqlExpression =
                                   match source.SqlExpression, gb, key with
                                   | BaseTable("",entity),_,_ -> OrderBy("",key,ascending,BaseTable(alias,entity))
                                   | _, Some gbv, GroupColumn(KeyOp(""), _) -> 
                                        gbv |> snd |> List.fold(fun exprstate (al,itm) ->
                                            OrderBy(al,itm,ascending,exprstate)) source.SqlExpression
                                   | _ ->  OrderBy(alias,key,ascending,source.SqlExpression)
                            Activator.CreateInstance(ty, [| source.DataContext |> box; source.Provider; sqlExpression; source.TupleIndex |]) :?> IQueryable<'T>
                    | MethodCall(None, (MethodWithName "OrderBy" | MethodWithName "OrderByDescending" as meth), [SourceWithQueryData source; OptionalQuote (Lambda([ParamName param], OptionalConvertOrTypeAs (Constant(v,t))))])
                    | MethodCall(None, (MethodWithName "ThenBy" | MethodWithName "ThenByDescending" as meth), [SourceWithQueryData source; OptionalQuote (Lambda([ParamName param], OptionalConvertOrTypeAs (Constant(v,t)))) ]) ->
                        let ty = typeof<SqlOrderedQueryable<'T>>
                        Activator.CreateInstance(ty, [| source.DataContext |> box; source.Provider; source.SqlExpression; source.TupleIndex |]) :?> IQueryable<'T>
                        
                    | MethodCall(None, (MethodWithName "Distinct" as meth), [ SourceWithQueryData source ]) ->
                        let ty = typeof<SqlOrderedQueryable<'T>>
                        Activator.CreateInstance(ty, [| source.DataContext |> box; source.Provider; Distinct(source.SqlExpression); source.TupleIndex |]) :?> IQueryable<'T>

                    | MethodCall(None, (MethodWithName "Where" as meth), [ SourceWithQueryData source; OptionalQuote qual ]) ->
                        parseWhere meth source qual
//                    | MethodCall(None, (MethodWithName "GroupBy" | MethodWithName "GroupJoin" as meth),
//                                    [ SourceWithQueryData source;
//                                      OptionalQuote (Lambda([ParamName lambdaparam], exp) as lambda1);
//                                      OptionalQuote (Lambda([ParamName _], _))
//                                      OptionalQuote (Lambda([ParamName _], _))]) 
//                    | MethodCall(None, (MethodWithName "GroupBy" | MethodWithName "GroupJoin" as meth),
//                                    [ SourceWithQueryData source;
//                                      OptionalQuote (Lambda([ParamName lambdaparam], exp) as lambda1);
//                                      OptionalQuote (Lambda([ParamName _], _))])
                    | MethodCall(None, (MethodWithName "GroupBy" as meth),
                                    [ SourceWithQueryData source;
                                      OptionalQuote (Lambda([ParamName lambdaparam], exp) as lambda1);
                                      OptionalQuote (Lambda([ParamName lambdaparam2], exp2) as lambda2) ]) ->
                        let lambda = lambda1 :?> LambdaExpression
                        let lambdae2 = lambda2 :?> LambdaExpression
                        let ty, data, sourceEntityName = parseGroupBy meth source lambdaparam "" [lambda; lambdae2] exp ""
                        let vals = { data with Projection = Some lambda2 }
                        let expr = SelectMany(sourceEntityName,"grp",GroupQuery(vals), source.SqlExpression)

                        ty.GetConstructors().[0].Invoke [| source.DataContext; source.Provider; expr; source.TupleIndex;|] :?> IQueryable<'T>

                    | MethodCall(None, (MethodWithName "GroupBy" as meth),
                                    [ SourceWithQueryData source;
                                      OptionalQuote (Lambda([ParamName lambdaparam], exp) as lambda1)]) ->
                        let lambda = lambda1 :?> LambdaExpression
                        let ty, data, sourceEntityName = parseGroupBy meth source lambdaparam "" [lambda] exp ""
                        let expr = SelectMany(sourceEntityName,"grp",GroupQuery(data), source.SqlExpression)

                        ty.GetConstructors().[0].Invoke [| source.DataContext; source.Provider; expr; source.TupleIndex;|] :?> IQueryable<'T>

                    | MethodCall(None, (MethodWithName "Join" | MethodWithName "GroupJoin" as meth),
                                    [ SourceWithQueryData source;
                                      SourceWithQueryData dest
                                      OptionalQuote (Lambda([ParamName sourceAlias],SqlColumnGet(sourceTi,sourceKey,_)))
                                      OptionalQuote (Lambda([ParamName destAlias],SqlColumnGet(_,destKey,_)))
                                      OptionalQuote projection ]) ->
                        let sourceTi,sourceKey =
                            match sourceKey, source.SqlExpression with
                            | GroupColumn(KeyOp "", KeyColumn "Key"), SelectMany(_,_,GroupQuery g,_) when (g.KeyColumns.Length = 1) ->
                                g.KeyColumns.[0]
                            | _ -> sourceTi, sourceKey
                        let destEntity, isOuter0, isNullableOuter0, subFilters =
                            match decomposeJoinDestination dest with
                            | Some(innerAlias, destEntity, isOuter, isNullableOuter, filters) ->
                                if isOuter && not filters.IsEmpty then failwithf "A filtered sub-query is not supported as a left-join destination (%A)." dest.SqlExpression
                                destEntity, isOuter, isNullableOuter, (filters |> List.map (remapConditionAliases innerAlias destAlias))
                            | None -> failwithf "Unexpected join destination entity expression (%A)." dest.SqlExpression
                        // F# `leftOuterJoin ... into g` (a GroupJoin whose result selector uses DefaultIfEmpty)
                        // is a nullable left outer join.
                        let isLeftOuter = meth.Name = "GroupJoin" && containsDefaultIfEmpty projection
                        // A GroupJoin whose group is consumed as a value (g.Count() etc.) can't be a flat join.
                        if meth.Name = "GroupJoin" && not isLeftOuter then
                            match projection with
                            | :? LambdaExpression as pl when pl.Parameters.Count = 2 && groupUsedAsValue pl.Parameters.[1] pl.Body ->
                                failwith "groupJoin: aggregating or querying the join group is not supported. Flatten the group with `for x in g do` (inner join semantics), use `leftOuterJoin ... into g` with `for x in g.DefaultIfEmpty()`, or use groupBy for aggregates."
                            | _ -> ()
                        // A filtered sub-query can't be a left-join target (its filter would be hoisted to the
                        // outer WHERE, silently dropping the unmatched NULL rows). Same guard as the (!!) path.
                        if isLeftOuter && not subFilters.IsEmpty then failwithf "A filtered sub-query is not supported as a left-join destination (%A)." dest.SqlExpression
                        let isOuter = isOuter0 || isLeftOuter
                        let isNullableOuter = isNullableOuter0 || isLeftOuter
                        let sqlExpression =
                            match source.SqlExpression with
                            | BaseTable(alias,entity) when alias = "" ->
                                // special case here as above - this is the first call so replace the top of the tree here with the current base table alias and the select many
                                let data = { PrimaryKey = [destKey]; PrimaryTable = destEntity; ForeignKey = [sourceKey]; ForeignTable = entity; OuterJoin = isOuter; IsNullableOuter = isNullableOuter; RelDirection = RelationshipDirection.Parents}
                                if source.TupleIndex.Any(fun v -> v = sourceAlias) |> not then source.TupleIndex.Add sourceAlias
                                if source.TupleIndex.Any(fun v -> v = destAlias) |> not then source.TupleIndex.Add destAlias
                                SelectMany(sourceAlias,destAlias, LinkQuery(data),BaseTable(sourceAlias,entity))
                            | _ ->
                                let sourceAlias = if sourceTi <> "" then Utilities.resolveTuplePropertyName sourceTi source.TupleIndex else sourceAlias
                                if source.TupleIndex.Any(fun v -> v = sourceAlias) |> not then source.TupleIndex.Add sourceAlias
                                if source.TupleIndex.Any(fun v -> v = destAlias) |> not then source.TupleIndex.Add destAlias
                                // we don't actually have the "foreign" table name here in a join as that information is "lost" further up the expression tree.
                                // it's ok though because it can always be resolved later after the whole expression tree has been evaluated
                                let data = { PrimaryKey = [destKey]; PrimaryTable = destEntity; ForeignKey = [sourceKey];
                                             ForeignTable = {Schema="";Name="";Type=""};
                                             OuterJoin = isOuter; IsNullableOuter = isNullableOuter; RelDirection = RelationshipDirection.Parents }
                                SelectMany(sourceAlias,destAlias,LinkQuery(data),source.SqlExpression)

                        let sqlExpression = (sqlExpression, subFilters) ||> List.fold(fun acc f -> FilterClause(f, acc))
                        let ty = typeof<SqlQueryable<'T>>
                        Activator.CreateInstance(ty, [| source.DataContext |> box; source.Provider; sqlExpression; source.TupleIndex |]) :?> IQueryable<'T>

                    | MethodCall(None, (MethodWithName "Join" | MethodWithName "GroupJoin" as meth),
                                    [ SourceWithQueryData source;
                                      SourceWithQueryData dest
                                      OptionalQuote (Lambda([ParamName sourceAlias],TupleSqlColumnsGet(multisource)))
                                      OptionalQuote (Lambda([ParamName destAlias],TupleSqlColumnsGet(multidest)))
                                      OptionalQuote projection ]) ->
                        let destEntity, isOuter0, isNullableOuter0, subFilters =
                            match decomposeJoinDestination dest with
                            | Some(innerAlias, destEntity, isOuter, isNullableOuter, filters) ->
                                if isOuter && not filters.IsEmpty then failwithf "A filtered sub-query is not supported as a left-join destination (%A)." dest.SqlExpression
                                destEntity, isOuter, isNullableOuter, (filters |> List.map (remapConditionAliases innerAlias destAlias))
                            | None -> failwithf "Unexpected join destination entity expression (%A)." dest.SqlExpression
                        // F# `leftOuterJoin ... into g` (a GroupJoin whose result selector uses DefaultIfEmpty)
                        // is a nullable left outer join.
                        let isLeftOuter = meth.Name = "GroupJoin" && containsDefaultIfEmpty projection
                        // A GroupJoin whose group is consumed as a value (g.Count() etc.) can't be a flat join.
                        if meth.Name = "GroupJoin" && not isLeftOuter then
                            match projection with
                            | :? LambdaExpression as pl when pl.Parameters.Count = 2 && groupUsedAsValue pl.Parameters.[1] pl.Body ->
                                failwith "groupJoin: aggregating or querying the join group is not supported. Flatten the group with `for x in g do` (inner join semantics), use `leftOuterJoin ... into g` with `for x in g.DefaultIfEmpty()`, or use groupBy for aggregates."
                            | _ -> ()
                        // A filtered sub-query can't be a left-join target (its filter would be hoisted to the
                        // outer WHERE, silently dropping the unmatched NULL rows). Same guard as the (!!) path.
                        if isLeftOuter && not subFilters.IsEmpty then failwithf "A filtered sub-query is not supported as a left-join destination (%A)." dest.SqlExpression
                        let isOuter = isOuter0 || isLeftOuter
                        let isNullableOuter = isNullableOuter0 || isLeftOuter
                        let destKeys = multidest |> List.map(fun(_,dest,_)->dest)
                        let sourceKeys = multisource |> List.map(fun(_,source,_)->source)
                        let sqlExpression =
                            match source.SqlExpression with
                            | BaseTable(alias,entity) when alias = "" ->
                                // special case here as above - this is the first call so replace the top of the tree here with the current base table alias and the select many
                                let data = { PrimaryKey = destKeys; PrimaryTable = destEntity; ForeignKey = sourceKeys; ForeignTable = entity; OuterJoin = isOuter; IsNullableOuter = isNullableOuter; RelDirection = RelationshipDirection.Parents}
                                if source.TupleIndex.Any(fun v -> v = sourceAlias) |> not then source.TupleIndex.Add sourceAlias
                                if source.TupleIndex.Any(fun v -> v = destAlias) |> not then source.TupleIndex.Add destAlias
                                SelectMany(sourceAlias,destAlias, LinkQuery(data),BaseTable(sourceAlias,entity))
                            | _ ->
                                let sourceTi = multisource |> List.tryPick(fun(ti,_,_)->match ti with "" -> None | x -> Some x)
                                let sourceAlias = match sourceTi with None -> sourceAlias | Some x -> Utilities.resolveTuplePropertyName x source.TupleIndex
                                if source.TupleIndex.Any(fun v -> v = sourceAlias) |> not then source.TupleIndex.Add sourceAlias
                                if source.TupleIndex.Any(fun v -> v = destAlias) |> not then source.TupleIndex.Add destAlias
                                // we don't actually have the "foreign" table name here in a join as that information is "lost" further up the expression tree.
                                // it's ok though because it can always be resolved later after the whole expression tree has been evaluated
                                let data = { PrimaryKey = destKeys; PrimaryTable = destEntity; ForeignKey = sourceKeys;
                                             ForeignTable = {Schema="";Name="";Type=""};
                                             OuterJoin = isOuter; IsNullableOuter = isNullableOuter; RelDirection = RelationshipDirection.Parents }
                                SelectMany(sourceAlias,destAlias,LinkQuery(data),source.SqlExpression)

                        let sqlExpression = (sqlExpression, subFilters) ||> List.fold(fun acc f -> FilterClause(f, acc))
                        let ty = typeof<SqlQueryable<'T>>
                        Activator.CreateInstance(ty, [| source.DataContext |> box; source.Provider; sqlExpression; source.TupleIndex |]) :?> IQueryable<'T>

                    | MethodCall(None, (MethodWithName "SelectMany"),
                                    [ SourceWithQueryData source;
                                      OptionalQuote (Lambda([_], inner ));
                                      OptionalQuote (Lambda(projectionParams,_) as projection)  ]) ->
                        //let ty =
                        //    match projection with
                        //        | :? LambdaExpression as meth -> typedefof<SqlQueryable<_>>.MakeGenericType(meth.ReturnType)
                        //        | _ -> failwithf "unsupported projection in select many (%O)" projection

                        let ex = processSelectManys projectionParams.[1].Name inner source.SqlExpression projectionParams source 
                        let ty = typeof<SqlQueryable<'T>>
                        Activator.CreateInstance(ty, [| source.DataContext |> box; source.Provider; ex; source.TupleIndex |]) :?> IQueryable<'T>

                    | MethodCall(None, (MethodWithName "Select"), [ SourceWithQueryData source; OptionalQuote (Lambda([ v1 ], _) as lambda) ]) as whole ->
                        if groupConsumedAsValue lambda then
                            failwith "groupJoin: aggregating or querying the join group is not supported. Flatten the group with `for x in g do` (inner join semantics), use `leftOuterJoin ... into g` with `for x in g.DefaultIfEmpty()`, or use groupBy for aggregates."
                        let ty = typedefof<SqlQueryable<_>>.MakeGenericType((lambda :?> LambdaExpression).ReturnType )
                        if v1.Name.StartsWith "_arg" && Type.(<>)(v1.Type, typeof<SqlEntity>) && not(Utilities.isGrp v1.Type) then
                            // this is the projection from a join - ignore
                            // causing the ignore here will give us wrong return tyoe to deal with in convertExpression lambda handling
                            ty.GetConstructors().[0].Invoke [| source.DataContext; source.Provider; source.SqlExpression; source.TupleIndex; |] :?> IQueryable<_>
                        else
                            ty.GetConstructors().[0].Invoke [| source.DataContext; source.Provider; Projection(whole,source.SqlExpression); source.TupleIndex;|] :?> IQueryable<_>

                    | MethodCall(None,(MethodWithName("Union") | MethodWithName("Concat") | MethodWithName("Intersect") | MethodWithName("Except") as meth), [SourceWithQueryData source; SeqValuesQueryable values]) when (values :? IWithSqlService) -> 

                        let subquery = values :?> IWithSqlService
                        refuseLockedSubquery subquery
                        let dataContext = source.DataContext

                        // Rendered as the outer query is: a sub-query of IN / NOT IN computes its column in the database
                        let renderAs membershipSubquery =
                            use con = subquery.Provider.CreateConnection dataContext.ConnectionString
                            let useCanonicals = membershipSubquery || dataContext.SqlOperationsInSelect = SelectOperations.DatabaseSide
                            let (query,parameters,_,_) = QueryExpressionTransformer.convertExpressionWith membershipSubquery subquery.SqlExpression subquery.TupleIndex con subquery.Provider false useCanonicals
                            let ``nested param names`` = $"@param{abs(query.GetHashCode())}nested"
                            let rendered, modified = renameNestedParameters ``nested param names`` query parameters
                            rendered, (modified :> seq<IDbDataParameter>)

                        // The usual rendering is made here, so a sub-query that cannot be translated fails where it is composed
                        let usual = renderAs false
                        let render membershipSubquery = if membershipSubquery then renderAs true else usual

                        //let ty = typedefof<SqlQueryable<_>>.MakeGenericType(meth.GetGenericArguments().[0])
                        let utyp = 
                            match meth.Name with
                            | "Concat" -> UnionType.UnionAll
                            | "Union" -> UnionType.NormalUnion
                            | "Intersect" -> UnionType.Intersect
                            | "Except" -> UnionType.Except
                            | _ -> failwithf "Unsupported union type: %s" meth.Name


                        let ty = typeof<SqlQueryable<'T>>
                        Activator.CreateInstance(ty, [| source.DataContext |> box; source.Provider; Union(utyp,render,source.SqlExpression); source.TupleIndex |]) :?> IQueryable<'T>

                    | x -> failwith ("unrecognised method call " + x.ToString())

                member __.Execute(_: Expression) : obj =
                    failwith "Execute not implemented"

                member __.Execute<'T>(e: Expression) : 'T =
                    Common.QueryEvents.PublishExpression e
                    match e with
                    | MethodCall(_, (MethodWithName "First"), [Constant(query, _)]) ->
                        let svc = (query :?> IWithSqlService)
                        executeQuery svc.DataContext svc.Provider (Take(1,(svc.SqlExpression))) svc.TupleIndex
                        |> Seq.cast<'T>
                        |> Seq.head
                    | MethodCall(_, (MethodWithName "FirstOrDefault"), [ConstantOrNullableConstant(Some query)]) ->
                        let svc = (query :?> IWithSqlService)
                        executeQuery svc.DataContext svc.Provider (Take(1, svc.SqlExpression)) svc.TupleIndex
                        |> Seq.cast<'T>
                        |> Seq.tryFind (fun _ -> true)
                        |> Option.fold (fun _ x -> x) Unchecked.defaultof<'T>
                    | MethodCall(_, (MethodWithName "Single"), [Constant(query, _)]) ->
                        match (query :?> seq<_>) |> Seq.toList with
                        | [x] -> x
                        | [] -> raise <| InvalidOperationException("Encountered zero elements in the input sequence")
                        | _ -> raise <| InvalidOperationException("Encountered more than one element in the input sequence")
                    | MethodCall(_, (MethodWithName "SingleOrDefault"), [ConstantOrNullableConstant(Some query)]) ->
                        match (query :?> seq<_>) |> Seq.toList with
                        | [] -> Unchecked.defaultof<'T>
                        | [x] -> x
                        | _ -> raise <| InvalidOperationException("Encountered more than one element in the input sequence")
                    | MethodCall(None, (MethodWithName "Count"), [Constant(query, _)]) ->
                        let svc = (query :?> IWithSqlService)
                        let res = executeQueryScalar svc.DataContext svc.Provider (Count(svc.SqlExpression)) svc.TupleIndex 
                        if res = box DBNull.Value then Unchecked.defaultof<'T> else
                        (Utilities.convertTypes res typeof<'T>) :?> 'T
                    | MethodCall(None, (MethodWithName "Any" as meth), [ SourceWithQueryData source; OptionalQuote qual ]) ->
                        let limitedSource = 
                            {new IWithSqlService with 
                                member t.DataContext = source.DataContext
                                member t.SqlExpression = Take(1, source.SqlExpression) 
                                member t.Provider = source.Provider
                                member t.TupleIndex = source.TupleIndex }
                        let res = parseWhere meth limitedSource qual
                        res |> Seq.isEmpty |> not |> box :?> 'T
                    | MethodCall(None, (MethodWithName "All" as meth), [ SourceWithQueryData source; OptionalQuote qual ]) ->
                        let negativeCheck = 
                            match qual with
                            | :? LambdaExpression as la -> Expression.Lambda(Expression.Not(la.Body), la.Parameters) :> Expression
                            | _ -> Expression.Not(qual) :> Expression

                        let limitedSource = 
                            {new IWithSqlService with 
                                member t.DataContext = source.DataContext
                                member t.SqlExpression = Take(1, source.SqlExpression) 
                                member t.Provider = source.Provider
                                member t.TupleIndex = source.TupleIndex }
                        
                        let res = parseWhere meth limitedSource negativeCheck
                        res |> Seq.isEmpty |> box :?> 'T
                    | MethodCall(None, (MethodWithName "First" as meth), [ SourceWithQueryData source; OptionalQuote qual ]) ->
                        let limitedSource = 
                            {new IWithSqlService with 
                                member t.DataContext = source.DataContext
                                member t.SqlExpression = Take(1, source.SqlExpression) 
                                member t.Provider = source.Provider
                                member t.TupleIndex = source.TupleIndex }
                        let res = parseWhere meth limitedSource qual
                        res |> Seq.head |> box :?> 'T
                    | MethodCall(None, (MethodWithName "Average" | MethodWithName "Avg" | MethodWithName "Sum" | MethodWithName "Max" | MethodWithName "Min"
                                         | MethodWithName "Avg"  | MethodWithName "StdDev" | MethodWithName "StDev" | MethodWithName "StandardDeviation"
                                         | MethodWithName "Variance" as meth), [SourceWithQueryData source; 
                             OptionalQuote (Lambda([ParamName param], OptionalConvertOrTypeAs(SqlColumnGet(entity, op,_)))) 
                             ]) ->

                        let key = Utilities.getBaseColumnName op

                        let alias =
                             match entity with
                             | "" when source.SqlExpression.HasAutoTupled() && source.TupleIndex.Contains param -> param
                             | "" -> ""
                             | _ -> resolveTuplePropertyName entity source.TupleIndex

                        let sqlExpression =

                               let opName = 
                                    match meth.Name with
                                    | "Sum" -> SumOp(key)
                                    | "Max" -> MaxOp(key)
                                    | "Count" -> CountOp(key)
                                    | "Min" -> MinOp(key)
                                    | "Average" | "Avg" -> AvgOp(key)
                                    | "StdDev" | "StDev" | "StandardDeviation" -> StdDevOp(key)
                                    | "Variance" -> VarianceOp(key)
                                    | _ -> failwithf "Unsupported aggregation `%s` in execution expression `%s`" meth.Name (e.ToString())

                               match source.SqlExpression with
                               | BaseTable("",entity)  -> AggregateOp("",GroupColumn(opName, op),BaseTable(alias,entity))
                               | _ ->  
                                    //let ex = processSelectManys param innerProjection x projectionParams source 
                                    AggregateOp(alias,GroupColumn(opName, op),source.SqlExpression)

                        let res = executeQueryScalar source.DataContext source.Provider sqlExpression source.TupleIndex 
                        if res = box DBNull.Value then Unchecked.defaultof<'T> else
                        (Utilities.convertTypes res typeof<'T>) :?> 'T
                    | MethodCall(None, (MethodWithName "Contains"), [SourceWithQueryData source; 
                             OptionalQuote(OptionalFSharpOptionValue(ConstantOrNullableConstant(c))) 
                             ]) ->
                             
                        let sqlExpression =
                            match source.SqlExpression with 
                            | Projection(MethodCall(None, _, [SourceWithQueryData source; OptionalQuote (Lambda([ParamName param], OptionalConvertOrTypeAs(SqlColumnGet(entity,key,_)))) ]),BaseTable(alias,entity2)) ->
                                Count(Take(1,(FilterClause(Condition.And([alias, key, ConditionOperator.Equal, c],None),source.SqlExpression))))
                            | Projection(MethodCall(None, _, [SourceWithQueryData source; OptionalQuote (Lambda([ParamName param], OptionalConvertOrTypeAs(SqlColumnGet(entity,key,_)))) ]), current) ->
                                Count(Take(1,(FilterClause(Condition.And(["", key, ConditionOperator.Equal, c],None),current))))
                            | others ->
                                failwithf "Unsupported execution of contains expression `%s`" (e.ToString())

                        let res = executeQueryScalar source.DataContext source.Provider sqlExpression source.TupleIndex 
                        if res = box DBNull.Value then Unchecked.defaultof<'T> else
                        (Utilities.convertTypes res typeof<'T>) :?> 'T
                    | MethodCall(_, (MethodWithName "ElementAt"), [SourceWithQueryData source; Int position ]) ->
                        let skips = position - 1
                        executeQuery source.DataContext source.Provider (Take(1,(Skip(skips,source.SqlExpression)))) source.TupleIndex
                        |> Seq.cast<'T>
                        |> Seq.head
                    | e -> failwithf "Unsupported execution expression `%s`" (e.ToString())  }

    [<RequireQualifiedAccess>]
    type Agg =
        | Sum
        | Max
        | Count
        | Min
        | Average
        | Avg
        | StdDev
        | StDev
        | StandardDeviation
        | Variance

        override this.ToString() =
            match this with
            | Agg.Sum -> "Sum"
            | Agg.Max -> "Max"
            | Agg.Count -> "Count"
            | Agg.Min -> "Min"
            | Agg.Average -> "Average"
            | Agg.Avg -> "Avg"
            | Agg.StdDev -> "StdDev"
            | Agg.StDev -> "StDev"
            | Agg.StandardDeviation -> "StandardDeviation"
            | Agg.Variance -> "Variance"

    let getAgg<'T when 'T : comparison> (agg:Agg) (s:Linq.IQueryable<'T>) : 'T =

        match findSqlService s with
        | Some svc, wapper ->

            match svc.SqlExpression with
            | Projection(MethodCall(None, _, [SourceWithQueryData source; OptionalQuote (Lambda([ParamName param], OptionalConvertOrTypeAs(SqlColumnGet(entity,op,_)))) ]),_) ->
                    
                let key = Utilities.getBaseColumnName op

                let alias =
                        match entity with
                        | "" when source.SqlExpression.HasAutoTupled() -> param
                        | "" -> ""
                        | _ -> Utilities.resolveTuplePropertyName entity source.TupleIndex
                let sqlExpression =

                    let opName = 
                        match agg with
                        | Agg.Sum -> SumOp(key)
                        | Agg.Max -> MaxOp(key)
                        | Agg.Count -> CountOp(key)
                        | Agg.Min -> MinOp(key)
                        | Agg.Average | Agg.Avg -> AvgOp(key)
                        | Agg.StdDev | Agg.StDev | Agg.StandardDeviation -> StdDevOp(key)
                        | Agg.Variance -> VarianceOp(key)
                        | _ -> failwithf "Unsupported aggregation `%O` in execution expression `%s`" agg (source.SqlExpression.ToString())

                    match source.SqlExpression with
                    | BaseTable("",entity)  -> AggregateOp("",GroupColumn(opName, op),BaseTable(alias,entity))
                    | x -> AggregateOp(alias,GroupColumn(opName, op),source.SqlExpression)

                let res = executeQueryScalar source.DataContext source.Provider sqlExpression source.TupleIndex 
                if res = box DBNull.Value then Unchecked.defaultof<'T> else
                (Utilities.convertTypes res typeof<'T>) |> unbox
            | _ -> failwithf "Not supported %O. You must have last a select clause to a single column to aggregate. %s" agg (svc.SqlExpression.ToString())
        | None, _ -> failwithf "Supported only on SQLProvider database IQueryables. Was %s" (s.GetType().FullName)

module QueryFactory =
    let createRelated(dc:ISqlDataContext,provider:ISqlProvider,inst:SqlEntity,pe,pk,fe,fk,direction) : System.Linq.IQueryable<SqlEntity> =
            let parseKey k = KeyColumn k
            if direction = RelationshipDirection.Children then
                QueryImplementation.SqlQueryable<_>(dc,provider,
                    FilterClause(
                        Condition.And(["__base__",(parseKey fk),ConditionOperator.Equal, Some((inst :> IColumnHolder).GetColumn pk)],None),
                        BaseTable("__base__",Table.FromFullName fe)),ResizeArray<_>()) :> System.Linq.IQueryable<_>
            else
                QueryImplementation.SqlQueryable<_>(dc,provider,
                    FilterClause(
                        Condition.And(["__base__",(parseKey pk),ConditionOperator.Equal, Some(box<|(inst :> IColumnHolder).GetColumn fk)],None),
                        BaseTable("__base__",Table.FromFullName pe)),ResizeArray<_>()) :> System.Linq.IQueryable<_>

    let createEntities(dc:ISqlDataContext,provider:ISqlProvider,table:string) : System.Linq.IQueryable<SqlEntity> =
        QueryImplementation.SqlQueryable.Create(Table.FromFullName table,dc,provider)

module Seq =
    /// Execute SQLProvider query to get the sum of elements.
    let sumQuery<'T when 'T : comparison> : System.Linq.IQueryable<'T> -> 'T  = QueryImplementation.getAgg QueryImplementation.Agg.Sum
    /// Execute SQLProvider query to get the max of elements.
    let maxQuery<'T when 'T : comparison> : System.Linq.IQueryable<'T> -> 'T  = QueryImplementation.getAgg QueryImplementation.Agg.Max
    /// Execute SQLProvider query to get the min of elements.
    let minQuery<'T when 'T : comparison> : System.Linq.IQueryable<'T> -> 'T  = QueryImplementation.getAgg QueryImplementation.Agg.Min
    /// Execute SQLProvider query to get the avg of elements.
    let averageQuery<'T when 'T : comparison> : System.Linq.IQueryable<'T> -> 'T  = QueryImplementation.getAgg QueryImplementation.Agg.Average
    /// Execute SQLProvider query to get the standard deviation of elements.
    let stdDevQuery<'T when 'T : comparison> : System.Linq.IQueryable<'T> -> 'T  = QueryImplementation.getAgg QueryImplementation.Agg.StdDev
    /// Execute SQLProvider query to get the variance of elements.
    let varianceQuery<'T when 'T : comparison> : System.Linq.IQueryable<'T> -> 'T  = QueryImplementation.getAgg QueryImplementation.Agg.Variance

/// Query debugging and inspection utilities
module QueryInspection =

    /// Generates the SQL query string and parameters without executing the query.
    /// Note: This function creates a database connection to access schema metadata for SQL generation,
    /// but does not execute any queries against the database.
    /// This is useful for debugging, logging, or when you need to execute the query through ADO.NET directly.
    /// Returns a tuple of (SQL query string, array of parameter name-value pairs).
    let toQueryString (query:System.Linq.IQueryable<'T>) : string * (string * obj) array =
        match QueryImplementation.findSqlService query with
        | Some svc, _ ->
            use con = svc.Provider.CreateConnection svc.DataContext.ConnectionString
            let (sql, parameters, _, _) = 
                QueryExpression.QueryExpressionTransformer.convertExpression 
                    svc.SqlExpression 
                    svc.TupleIndex 
                    con 
                    svc.Provider 
                    false 
                    (svc.DataContext.SqlOperationsInSelect = SelectOperations.DatabaseSide)
            let paramArray = 
                parameters 
                |> Seq.map (fun p -> p.ParameterName, p.Value)
                |> Seq.toArray
            (sql, paramArray)
        | None, _ -> 
            failwithf "The provided query is not a SQLProvider IQueryable. Type: %s" (query.GetType().FullName)

    /// Extension methods for IQueryable to provide EF Core-like query inspection capabilities
    [<AutoOpen>]
    module IQueryableExtensions =
        
        type System.Linq.IQueryable<'T> with
            /// Generates the SQL query string and parameters without executing the query.
            /// Note: This method creates a database connection to access schema metadata for SQL generation,
            /// but does not execute any queries against the database.
            /// This is useful for debugging, logging, or when you need to execute the query through ADO.NET directly.
            /// Returns a tuple of (SQL query string, array of parameter name-value pairs).
            member this.ToQueryString() : string * (string * obj) array =
                toQueryString this

