-module(ekka_member_removal_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").
-include("ekka.hrl").

all() ->
    [t_registration_order, t_retained_copy, t_copy_before_removal, t_aborted_online, t_repeated_removal_aborted,
     t_repeated_abort_initiator_down, t_detached_schema,
     t_independent_caller, t_online_guard_worker, t_offline_leaving_event, t_rolling_activation, t_join_legacy_cluster,
     t_delayed_replica, t_offline_replica_returns, t_reconcile_down, t_unknown_abort,
     t_committed_before_record, t_schema_replay_before_record, t_record_retry_exhausted,
     t_join_nested_undef, t_duplicate_join_admission, t_join_during_removal,
     t_isolated_upgrade, t_foreign_schema_preserved, t_interrupted_stale_removal,
     t_committed_online_schema_replay, t_abort_retry, t_late_membership_reconcile,
     t_partitioned_target, t_coordinator_leaving, t_leave_peer_unavailable, t_attempt_result,
     t_cancel_before_prepare, t_shutdown_during_activation, t_contended_reconciliation].

init_per_suite(Config) ->
    Old = filename:join(proplists:get_value(priv_dir, Config), "ekka-0.8.1.19"),
    New = filename:join(proplists:get_value(priv_dir, Config), "ekka-candidate"),
    ok = ekka_rolling_upgrade_SUITE:prepare_base(Old, "0.8.1.19"),
    ok = ekka_rolling_upgrade_SUITE:prepare_upgrade(New),
    [{old, Old}, {new, New} | Config].

end_per_suite(_) -> ok.

init_per_testcase(t_shutdown_during_activation, Config) ->
    N = ekka_ct:start_slave(ekka, t_shutdown_during_activation),
    [{nodes, [N]} | Config];
init_per_testcase(Case, Config) ->
    Rolling = lists:member(Case, [t_rolling_activation, t_join_legacy_cluster, t_isolated_upgrade]),
    Count = case lists:member(Case, [t_retained_copy, t_rolling_activation, t_delayed_replica, t_offline_replica_returns,
                                     t_committed_before_record, t_join_legacy_cluster, t_repeated_removal_aborted,
                                     t_repeated_abort_initiator_down, t_schema_replay_before_record,
                                     t_foreign_schema_preserved, t_interrupted_stale_removal,
                                     t_committed_online_schema_replay, t_coordinator_leaving, t_leave_peer_unavailable]) of
        true -> 3;
        false -> 2
    end,
    Nodes = [ekka_ct:start_slave(node, list_to_atom(atom_to_list(Case) ++ integer_to_list(I)))
             || I <- lists:seq(1, Count)],
    try
        [begin
            case Rolling of
                true ->
                    Old = proplists:get_value(old, Config),
                    true = rpc:call(N, code, replace_path, [ekka, filename:join(Old, "ebin")]);
                _ -> ok
            end,
            ok = ekka_autoheal_SUITE:init_app_envs(N),
            case Case of
                t_partitioned_target -> ok = rpc:call(N, application, set_env, [ekka, cluster_autoheal, false]);
                _ -> ok
            end,
            ok = rpc:call(N, ekka, start, [])
        end || N <- Nodes],
        [A | Peers] = Nodes,
        ToJoin = case Case of t_join_legacy_cluster -> []; _ -> Peers end,
        [ok = rpc:call(N, ekka, join, [A]) || N <- ToJoin],
        case Rolling of
            true -> ok;
            _ -> [enable_callbacks(N) || N <- Nodes], await_enabled(A)
        end,
        [{nodes, Nodes} | Config]
    catch Class:Reason:Stack ->
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes),
        erlang:raise(Class, Reason, Stack)
    end.

end_per_testcase(_, Config) ->
    lists:foreach(fun ekka_ct:stop_slave/1, proplists:get_value(nodes, Config)).

enable_callbacks(N) ->
    ok = rpc:call(N, ekka, callback, [membership_guard, fun ?MODULE:guard/3]),
    ok = rpc:call(N, ekka, callback, [removal_lock, fun ?MODULE:lock/4]),
    ok = rpc:call(N, ekka_member_removal, ensure_started, []).

guard(N, _Targets, Action) ->
    Nodes = lists:usort([node() | ekka_mnesia:running_nodes()]),
    lock(N, self(), Nodes, Action).

lock(N, Owner, Nodes, Action) ->
    case global:trans({{route_cleanup, N}, Owner}, Action, Nodes, 0) of
        aborted -> {error, {route_cleanup_busy, N}};
        Result -> Result
    end.

await_enabled(N) -> await(fun() -> rpc:call(N, ekka_member_removal, protocol, []) =:= enabled end).
await(F) -> await(F, 200).
await(_, 0) -> ct:fail(condition_not_met);
await(F, Left) ->
    case F() of true -> ok; false -> timer:sleep(100), await(F, Left - 1) end.

phase(N, Target) -> rpc:call(N, ekka_member_removal, phase, [Target]).

t_online_guard_worker(Config) ->
    [B,C] = proplists:get_value(nodes, Config),
    ok = rpc:call(B, ekka, callback, [membership_guard, fun ?MODULE:guard_in_worker/3]),
    ?assertEqual(ok, rpc:call(B, ekka, force_leave, [C], 15000)),
    ?assertEqual(removed, phase(B,C)),
    ?assertEqual([C], rpc:call(C, ekka_mnesia, cluster_nodes, [all])),
    ?assert(ekka:is_running(C, ekka)).

guard_in_worker(Node, Targets, Action) ->
    {Pid, Ref} = spawn_monitor(fun() -> exit({guard_result, guard(Node, Targets, Action)}) end),
    receive
        {'DOWN', Ref, process, Pid, Reason} ->
            {guard_result, Result} = Reason,
            Result
    end.

t_offline_leaving_event(Config) ->
    [B,C] = proplists:get_value(nodes, Config),
    Test = self(),
    Monitor = fun
        ({membership, {node, leaving, N}}) when N =:= C ->
            Test ! {leaving, ekka_member_removal:phase(N), ekka_member_removal:member(N),
                    ekka_membership:lookup_member(N)};
        (_) -> ok
    end,
    ok = rpc:call(B, ekka, monitor, [membership, Monitor]),
    ok = ekka_ct:stop_slave(C),
    await(fun() ->
        case rpc:call(B, ekka_membership, lookup_member, [C]) of
            #member{status = down, mnesia = stopped} -> true;
            _ -> false
        end
    end),
    ok = rpc:call(B, ekka, force_leave, [C]),
    gen_server:cast({ekka_member_removal, B}, reconcile),
    await(fun() -> rpc:call(B, ekka_membership, lookup_member, [C]) =:= false end),
    receive {leaving, removed, false, false} -> ok after 2000 -> ct:fail(no_leaving_notification) end,
    gen_server:cast({ekka_membership, B}, {reconcile_removed_member, C}),
    _ = sys:get_state({ekka_membership, B}),
    receive {leaving, _, _, _} -> ct:fail(duplicate_leaving_notification) after 0 -> ok end.

t_registration_order(Config) ->
    [A,B] = proplists:get_value(nodes, Config),
    [begin
        ok = rpc:call(First, ekka_member_removal, register_pending, [Second, make_ref()]),
        ?assertEqual({error, no_retained_disc_copy}, rpc:call(Second, ekka, force_leave, [First])),
        ?assertEqual(none, phase(Second, First)),
        ?assert(ekka:is_running(First, ekka)),
        ?assertEqual(pending, phase(First, Second)),
        ok = rpc:call(First, ekka_member_removal, finish, [Second, {aborted, none}])
    end || {First, Second} <- [{A,B},{B,A}]].

t_retained_copy(Config) ->
    [A,B,D] = proplists:get_value(nodes, Config),
    ok = rpc:call(D, sys, suspend, [ekka_member_removal]),
    {atomic, ok} = rpc:call(A, mnesia, del_table_copy, [ekka_member_removal,D]),
    ok = rpc:call(A, ekka_member_removal, register_pending, [B, make_ref()]),
    ?assertEqual({error, no_retained_disc_copy},
                 rpc:call(B, ekka_member_removal, register_pending, [A, make_ref()])),
    ok = rpc:call(A, ekka_member_removal, finish, [B, {aborted, none}]),
    ok = rpc:call(D, ekka_member_removal, copy, []),
    true = rpc:call(D, ekka_member_removal, local_ready, []),
    One = rpc:async_call(D, ekka, force_leave, [A]),
    Two = rpc:async_call(D, ekka, force_leave, [B]),
    ?assertEqual(ok, rpc:yield(One)),
    ?assertEqual(ok, rpc:yield(Two)),
    ?assertEqual([removed,removed], [phase(D,N) || N <- [A,B]]).

t_copy_before_removal(Config) ->
    [A,C] = proplists:get_value(nodes, Config),
    Table = ekka_member_removal,
    Historical = 'removed-before-copy@127.0.0.1',
    ok = rpc:call(A, sys, suspend, [Table]),
    {atomic, ok} = rpc:call(A, mnesia, del_table_copy, [Table, A]),
    ?assertEqual([C], rpc:call(A, mnesia, table_info, [Table, active_replicas])),
    ok = rpc:call(C, mnesia, dirty_write, [{Table, Historical, removed}]),
    Test = self(),
    ok = rpc:call(A, meck, new, [mnesia_schema, [unstick, passthrough, no_link]]),
    ok = rpc:call(A, meck, expect, [mnesia_schema, add_table_copy, fun
        (Tab, N, disc_copies) when Tab =:= Table, N =:= A ->
            Test ! {copy_requested, self(), mnesia:is_transaction()},
            receive
                fail_copy -> {aborted, injected_copy_failure};
                proceed_copy -> meck:passthrough([Tab, N, disc_copies]);
                pause_after_copy ->
                    Result = meck:passthrough([Tab, N, disc_copies]),
                    Test ! {copy_completed, self(), Result},
                    receive finish_copy -> Result after 10000 -> error(copy_not_accepted) end
            after 10000 -> error(copy_not_released)
            end;
        (Tab, N, Type) -> meck:passthrough([Tab, N, Type])
    end]),
    ok = rpc:call(C, ekka, callback, [prepare, fun(leave) ->
        Test ! {prepared, self()},
        receive proceed -> application:stop(ekka) after 10000 -> error(prepare_not_released) end
    end]),
    Failure = rpc:async_call(A, ekka, force_leave, [C]),
    receive {copy_requested, Worker, false} -> Worker ! fail_copy
    after 5000 -> ct:fail(copy_not_requested_outside_transaction)
    end,
    ?assertEqual({value, {error, no_retained_disc_copy}}, rpc:nb_yield(Failure, 5000)),
    ?assertEqual(none, phase(C,C)),
    ?assert(ekka:is_running(C, ekka)),
    ?assertEqual(running, rpc:call(A, ekka_cluster, status, [C])),
    receive {prepared, _} -> ct:fail(prepared_after_failed_copy) after 0 -> ok end,
    Racing = rpc:async_call(A, ekka, force_leave, [C]),
    receive {copy_requested, Copying, false} -> Copying ! pause_after_copy
    after 5000 -> ct:fail(no_concurrent_copy)
    end,
    receive {copy_completed, CopyingPid, {atomic, ok}} ->
        ok = rpc:call(C, ekka_member_removal, register_pending, [A, make_ref()]),
        CopyingPid ! finish_copy
    after 5000 -> ct:fail(copy_did_not_complete)
    end,
    ?assertEqual({value, {error, no_retained_disc_copy}}, rpc:nb_yield(Racing, 5000)),
    ?assertEqual(none, phase(C,C)),
    ?assertEqual(running, rpc:call(A, ekka_cluster, status, [C])),
    receive {prepared, _} -> ct:fail(prepared_with_departing_replica) after 0 -> ok end,
    ok = rpc:call(C, ekka_member_removal, finish, [A, {aborted, none}]),
    {atomic, ok} = rpc:call(A, mnesia, del_table_copy, [Table, A]),
    Success = rpc:async_call(C, ekka, leave, []),
    receive {copy_requested, Retrying, false} ->
        ?assertEqual(none, phase(C,C)),
        Retrying ! proceed_copy
    after 5000 -> ct:fail(copy_not_retried)
    end,
    Finalizer = receive {prepared, Pid} -> Pid after 5000 -> ct:fail(prepare_not_called) end,
    try
        ?assertEqual(pending, phase(A,C)),
        ?assert(rpc:call(A, ekka_member_removal, local_ready, [])),
        ?assertEqual(removed, phase(A,Historical))
    after
        Finalizer ! proceed
    end,
    ?assertEqual({value, ok}, rpc:nb_yield(Success, 10000)),
    ?assertEqual([A], rpc:call(A, mnesia, table_info, [Table, disc_copies])),
    ?assertEqual(removed, phase(A,C)),
    ?assertEqual(removed, phase(A,Historical)).

t_aborted_online(Config) ->
    [A,B] = proplists:get_value(nodes, Config),
    ok = rpc:call(A, meck, new, [ekka_mnesia,[passthrough,no_link]]),
    ok = rpc:call(A, meck, expect, [ekka_mnesia,del_schema_copy,fun(_) -> {error,injected_abort} end]),
    ?assertEqual({error,injected_abort}, rpc:call(A, ekka, force_leave, [B])),
    ?assertEqual(none, phase(A,B)),
    ?assert(ekka:is_running(B, ekka)),
    ?assertEqual(running, rpc:call(A, ekka_cluster, status, [B])).

t_cancel_before_prepare(Config) ->
    [A,C] = proplists:get_value(nodes, Config),
    Sup = rpc:call(C, erlang, whereis, [ekka_sup]),
    ?assert(is_pid(Sup)),
    ok = rpc:call(C, meck, new, [ekka_cluster, [passthrough, no_link]]),
    Verify = fun(Previous) ->
        Check = fun() -> ekka_member_removal:phase(C) =:= Previous end,
        ?assertEqual(ignore, rpc:call(A, ekka_cluster, force_leave, [C, Check])),
        ?assertEqual(Previous, phase(A,C)),
        ?assertEqual(true, rpc:call(A, ekka_member_removal, member, [C])),
        ?assertEqual(0, rpc:call(C, meck, num_calls, [ekka_cluster, prepare, [leave]])),
        ?assertEqual(Sup, rpc:call(C, erlang, whereis, [ekka_sup]))
    end,
    Verify(none),
    ok = rpc:call(A, ekka_member_removal, register_pending, [C, make_ref()]),
    ok = rpc:call(A, ekka_member_removal, finish, [C, schema_committed]),
    Verify(removed).

t_repeated_removal_aborted(Config) ->
    [A,B,C] = proplists:get_value(nodes, Config),
    ok = stop_clean(A),
    ok = stop_clean(C),
    ok = rpc:call(B, ekka, force_leave, [C]),
    A = ekka_ct:start_slave(node, name(A)),
    ok = rpc:call(A, ekka, start, []),
    assert_restored_schema_preserves_removal(A, B, C),
    ok = rpc:call(B, meck, new, [ekka_mnesia, [passthrough, no_link]]),
    ok = rpc:call(B, meck, expect, [ekka_mnesia, del_schema_copy,
                                    fun(_) -> {error, injected_abort} end]),
    ?assertEqual({error, injected_abort}, rpc:call(B, ekka, force_leave, [C])),
    ?assertEqual([removed, removed], [phase(N, C) || N <- [A,B]]).

t_repeated_abort_initiator_down(Config) ->
    [A,B,C] = proplists:get_value(nodes, Config),
    ok = stop_clean(A),
    ok = stop_clean(C),
    ok = rpc:call(B, ekka, force_leave, [C]),
    A = ekka_ct:start_slave(node, name(A)),
    ok = rpc:call(A, ekka, start, []),
    assert_restored_schema_preserves_removal(A, B, C),
    C = ekka_ct:start_slave(node, name(C)),
    ok = rpc:call(C, ekka, start, []),
    enable_callbacks(C),
    Cookie = rpc:call(C, mnesia, table_info, [schema, cookie]),
    ok = rpc:call(B, ekka, callback, [membership_guard, fun ?MODULE:guard_in_worker/3]),
    ok = rpc:call(B, meck, new, [ekka_mnesia, [passthrough, no_link]]),
    ok = rpc:call(B, meck, expect, [ekka_mnesia, del_schema_copy, fun(N) ->
        pending_after_removal = ekka_member_removal:phase(N),
        {error, injected_abort}
    end]),
    ok = rpc:call(B, meck, new, [ekka_member_removal, [passthrough, no_link]]),
    Test = self(),
    ok = rpc:call(B, meck, expect, [ekka_member_removal, finish, fun(N, Outcome) ->
        ok = meck:passthrough([N, Outcome]),
        case Outcome of
            {aborted, removed} ->
                Test ! old_decision_restored,
                receive never -> ok end;
            _ -> ok
        end
    end]),
    _ = rpc:async_call(B, ekka, force_leave, [C]),
    receive old_decision_restored -> ok after 5000 -> ct:fail(no_abort) end,
    ?assertEqual(no, rpc:call(C, mnesia, system_info, [is_running])),
    ?assertEqual(removed, phase(A,C)),
    ok = ekka_ct:stop_slave(B),
    await(fun() -> ekka:is_running(C, ekka) end, 120),
    ?assertEqual(Cookie, rpc:call(C, mnesia, table_info, [schema, cookie])),
    ?assertEqual(running, rpc:call(A, ekka_cluster, status, [C])),
    ?assertEqual(removed, phase(A,C)).

t_detached_schema(Config) ->
    [A,B] = proplists:get_value(nodes, Config),
    ok = ekka_ct:stop_slave(B),
    Test = self(),
    Locker = spawn(A, fun() ->
        {atomic,ok} = mnesia:transaction(fun() ->
            mnesia:write_lock_table(schema),
            Test ! {locked,self()},
            receive release -> ok end
        end)
    end),
    receive {locked, Locker} -> ok after 5000 -> ct:fail(schema_lock) end,
    try
        Command = rpc:async_call(A, ekka, force_leave, [B]),
        await(fun() -> phase(A,B) =:= pending end),
        [{undefined,Worker,worker,_}] = rpc:call(A, supervisor, which_children, [ekka_removal_workers]),
        await(fun() -> rpc:call(A, ?MODULE, has_coordinator, [Worker]) end),
        exit(Worker, kill),
        ?assertMatch({error,{removal_interrupted,_}}, rpc:yield(Command)),
        await(fun() -> rpc:call(A, supervisor, which_children, [ekka_removal_workers]) =:= [] end),
        ?assertMatch({error,{previous_removal_unconfirmed,_}}, rpc:call(A, ekka, force_leave, [B])),
        ?assertMatch({error,{previous_removal_unconfirmed,_}}, rpc:call(A, ekka_removal_worker, admission, [B])),
        ?assertEqual(pending, phase(A,B))
    after Locker ! release end,
    await(fun() -> phase(A,B) =:= removed end).

has_coordinator(Worker) ->
    lists:any(fun(Pid) ->
        case process_info(Pid,dictionary) of
            {dictionary,D} -> lists:member({transaction_client,Worker},D);
            _ -> false
        end
    end, processes()).

t_independent_caller(Config) ->
    [A,B] = proplists:get_value(nodes, Config),
    Test = self(),
    ok = rpc:call(B, ekka, callback, [prepare,fun(leave) ->
        Test ! {preparing,self()},
        receive proceed -> application:stop(ekka) end
    end]),
    Caller = spawn(A, fun() -> ekka:force_leave(B) end),
    Finalizer = receive {preparing,P} -> P after 5000 -> ct:fail(prepare) end,
    ?assertEqual(rpc:call(B, erlang, whereis, [init]),
                 element(2,rpc:call(B, erlang, process_info, [Finalizer,group_leader]))),
    exit(Caller, kill),
    Finalizer ! proceed,
    await(fun() -> phase(A,B) =:= removed end),
    await(fun() -> rpc:call(B,ekka_mnesia,cluster_nodes,[all]) =:= [B] andalso ekka:is_running(B,ekka) end).

t_rolling_activation(Config) ->
    [A,B,C] = proplists:get_value(nodes, Config),
    Upgrade = fun(N) ->
        ekka_rolling_upgrade_SUITE:upgrade(N,Config),
        enable_callbacks(N)
    end,
    Upgrade(A),
    await(fun() ->
        case rpc:call(A, mnesia, table_info, [ekka_member_removal, disc_copies]) of
            Copies when is_list(Copies) -> lists:sort(Copies) =:= lists:sort([A,B,C]);
            _ -> false
        end
    end),
    ?assertEqual(legacy,rpc:call(A,ekka_member_removal,protocol,[])),
    Upgrade(B),
    ?assertEqual(legacy,rpc:call(B,ekka_member_removal,protocol,[])),
    stopped = rpc:call(C, mnesia, stop, []),
    ok = rpc:call(A,ekka_member_removal,ensure_started,[]),
    ?assertEqual(legacy,rpc:call(A,ekka_member_removal,protocol,[])),
    ok = rpc:call(C,mnesia,start,[]),
    ok = rpc:call(C, mnesia, wait_for_tables, [[ekka_member_removal], 10000]),
    ok = rpc:call(A, sys, suspend, [ekka_member_removal]),
    ok = rpc:call(B, sys, suspend, [ekka_member_removal]),
    {atomic, ok} = rpc:call(A, mnesia, del_table_copy, [ekka_member_removal, C]),
    ekka_rolling_upgrade_SUITE:upgrade(C, Config),
    ok = rpc:call(C, ekka_cluster_sup, ensure_removal_workers, []),
    ok = rpc:call(C, ekka, callback, [removal_lock, fun ?MODULE:lock/4]),
    ok = rpc:call(C, ekka, callback, [membership_guard, fun ?MODULE:guard/3]),
    Test = self(),
    ok = rpc:call(A, meck, new, [mnesia_schema, [passthrough, unstick, no_link]]),
    ok = rpc:call(A, meck, expect, [mnesia_schema, add_table_copy, fun
        (ekka_member_removal, N, disc_copies) when N =:= C ->
            Test ! {copy_requested, self()},
            receive restore_copy -> meck:passthrough([ekka_member_removal, N, disc_copies])
            after 10000 -> error(copy_not_released) end;
        (Tab, N, Type) -> meck:passthrough([Tab, N, Type])
    end]),
    ok = rpc:call(A, sys, resume, [ekka_member_removal]),
    ok = rpc:call(A, ekka_member_removal, ensure_started, []),
    receive {copy_requested, Copy} ->
        ?assertEqual(legacy, rpc:call(A, ekka_member_removal, protocol, [])),
        ?assertNot(rpc:call(C, ekka_member_removal, local_ready, [])),
        Copy ! restore_copy
    after 5000 -> ct:fail(copy_not_requested) end,
    ok = rpc:call(B, sys, resume, [ekka_member_removal]),
    enable_callbacks(C),
    await_enabled(A),
    [true = rpc:call(N,ekka_member_removal,local_ready,[]) || N <- [A,B,C]],
    ok = ekka_ct:stop_slave(C),
    ok = rpc:call(A,ekka,force_leave,[C]),
    ?assertEqual(removed,phase(B,C)),
    ok = rpc:call(B,ekka,stop,[]),
    stopped = rpc:call(B,mnesia,stop,[]),
    ok = rpc:call(B,ekka,start,[]),
    ?assertEqual(enabled,rpc:call(B,ekka_member_removal,protocol,[])),
    ?assertEqual(removed,phase(B,C)).

t_join_legacy_cluster(Config) ->
    [Old, New, JoiningOld] = proplists:get_value(nodes, Config),
    ekka_rolling_upgrade_SUITE:upgrade(New, Config),
    enable_callbacks(New),
    await_enabled(New),
    ?assertNot(lists:member(ekka_member_removal, rpc:call(Old,mnesia,system_info,[tables]))),
    ?assertEqual({error, node_not_in_cluster}, rpc:call(New, ekka, force_leave, [Old])),
    ok = rpc:call(New, ekka, join, [Old]),
    ?assertEqual({error, {already_in_cluster, Old}}, rpc:call(New, ekka, join, [Old])),
    ?assert(ekka:is_running(New, ekka)),
    ?assertEqual(legacy, rpc:call(New,ekka_member_removal,protocol,[])),
    ok = rpc:call(JoiningOld, ekka, join, [Old]),
    ok = rpc:call(New, ekka_member_removal, ensure_started, []),
    await(fun() ->
        case rpc:call(New,mnesia,table_info,[ekka_member_removal,disc_copies]) of
            Copies when is_list(Copies) -> lists:sort(Copies) =:= lists:sort([Old,New,JoiningOld]);
            _ -> false
        end
    end),
    ok = rpc:call(JoiningOld,ekka,leave,[]),
    ?assertEqual(none, phase(New,JoiningOld)),
    ekka_rolling_upgrade_SUITE:upgrade(Old, Config),
    enable_callbacks(Old),
    await_enabled(Old),
    ?assertEqual(none, phase(New,JoiningOld)).

t_delayed_replica(Config) ->
    [A,B,C] = proplists:get_value(nodes, Config),
    ok = stop_clean(A),
    ok = stop_clean(C),
    ok = rpc:call(B,ekka,force_leave,[C]),
    ?assertEqual(removed, phase(B,C)),
    ct:pal("Before cold start: ~p", [replica_info(B)]),
    ok = stop_clean(B),
    %% Reuse the same database directories in this test process.
    A = ekka_ct:start_slave(node, name(A)),
    StartA = rpc:async_call(A,ekka,start,[]),
    await(fun() -> rpc:call(A,mnesia,system_info,[is_running]) =:= yes end),
    ?assertEqual(timeout, rpc:nb_yield(StartA, 500)),
    B = ekka_ct:start_slave(node, name(B)),
    ok = rpc:call(B,ekka,start,[]),
    ok = rpc:yield(StartA),
    ct:pal("Cold start: ~p", [[replica_info(N) || N <- [A,B]]]),
    assert_restored_schema_preserves_removal(A, B, C),
    ?assertEqual(removed, phase(A,C)),
    ?assertEqual(enabled, rpc:call(A,ekka_member_removal,protocol,[])),
    ok = stop_clean(A),
    ok = stop_clean(B),
    B = ekka_ct:start_slave(node, name(B)),
    ok = rpc:call(B,ekka,start,[]),
    ?assertEqual(removed,phase(B,C)).

t_offline_replica_returns(Config) ->
    [A,B,C] = proplists:get_value(nodes, Config),
    ok = stop_clean(A),
    ok = stop_clean(C),
    ok = rpc:call(B,ekka,force_leave,[C]),
    ?assertEqual(removed, phase(B,C)),
    ?assertNot(lists:member(C, rpc:call(B,mnesia,system_info,[db_nodes]))),
    A = ekka_ct:start_slave(node, name(A)),
    ok = rpc:call(A,ekka,start,[]),
    ct:pal("Returning replica with live source: ~p", [[replica_info(N) || N <- [A,B]]]),
    assert_restored_schema_preserves_removal(A, B, C),
    ?assertEqual(removed, phase(A,C)).

assert_restored_schema_preserves_removal(A, B, C) ->
    lists:foreach(fun(N) ->
        enable_callbacks(N),
        ?assert(lists:member(C, rpc:call(N, mnesia, system_info, [db_nodes]))),
        ?assertNot(lists:member(C, rpc:call(N, mnesia, system_info, [running_db_nodes]))),
        await(fun() ->
            case rpc:call(N, ekka_removal_worker, reconcile, [C]) of
                ok -> true;
                {error, {route_cleanup_busy, C}} -> false
            end
        end),
        ?assertEqual(removed, phase(N, C))
    end, [A,B]).

stop_clean(Node) ->
    ok = rpc:call(Node, ekka, stop, []),
    stopped = rpc:call(Node, mnesia, stop, []),
    ekka_ct:stop_slave(Node).

replica_info(N) ->
    {N, rpc:call(N,mnesia,system_info,[directory]),
     rpc:call(N,mnesia,system_info,[db_nodes]),
     rpc:call(N,mnesia,table_info,[ekka_member_removal,load_node]),
     rpc:call(N,ekka_member_removal,decisions,[])}.

name(N) -> list_to_atom(hd(string:split(atom_to_list(N), "@"))).

t_reconcile_down(Config) ->
    [A,B] = proplists:get_value(nodes, Config),
    Notice = {reconcile_removed_member,B},
    ok = rpc:call(A, sys, suspend, [ekka_member_removal]),
    ok = rpc:call(A, mnesia, dirty_write, [{ekka_member_removal,B,removed}]),
    Member = fun() -> rpc:call(A, ekka_membership, lookup_member, [B]) end,
    Notify = fun() ->
        ok = rpc:call(A,gen_server,cast,[ekka_membership,Notice]),
        _ = rpc:call(A,sys,get_state,[ekka_membership])
    end,
    Up = Member(),
    Notify(),
    ?assertEqual(Up, Member()),
    ok = ekka_ct:stop_slave(B),
    await(fun() ->
        case Member() of #member{status = down, mnesia = stopped} -> true; _ -> false end
    end),
    Down = Member(),
    Notify(),
    ?assertEqual(Down, Member()),
    ok = rpc:call(A, ekka_member_removal, register_pending, [B, make_ref()]),
    ok = rpc:call(A, ekka_mnesia, del_schema_copy, [B]),
    Notify(),
    ?assertEqual(Down, Member()),
    ok = rpc:call(A, ekka_member_removal, finish, [B,removed]),
    Notify(),
    ?assertEqual(false, Member()),
    Notify(),
    ?assertEqual(false, Member()).

t_unknown_abort(Config) ->
    [A,B] = proplists:get_value(nodes, Config),
    Test = self(),
    ok = rpc:call(A, meck, new, [ekka_mnesia,[passthrough,no_link]]),
    ok = rpc:call(A, meck, expect, [ekka_mnesia,del_schema_copy,fun(_) ->
        Test ! {lost_result,self()}, receive stop -> exit(kill) end
    end]),
    Cmd = rpc:async_call(A,ekka,force_leave,[B]),
    Worker = receive {lost_result,P} -> P after 5000 -> ct:fail(no_worker) end,
    Worker ! stop,
    ?assertMatch({error,{removal_interrupted,_}}, rpc:yield(Cmd)),
    await(fun() -> rpc:call(A, supervisor, which_children, [ekka_removal_workers]) =:= [] end),
    [begin
        ?assertMatch({error,{previous_removal_unconfirmed,#{initiator := A}}}, rpc:call(A,ekka,force_leave,[B])),
        ?assertEqual(pending,phase(A,B)),
        ?assertEqual(no,rpc:call(B,mnesia,system_info,[is_running])),
        ?assertNot(ekka:is_running(B,ekka))
    end || _ <- lists:seq(1,3)],
    ?assertEqual(1,rpc:call(A,meck,num_calls,[ekka_mnesia,del_schema_copy,[B]])).

t_committed_before_record(Config) ->
    [A,B,C] = proplists:get_value(nodes, Config),
    ok = ekka_ct:stop_slave(C),
    Test = self(),
    ok = rpc:call(B,meck,new,[ekka_member_removal,[passthrough,no_link]]),
    ok = rpc:call(B,meck,expect,[ekka_member_removal,finish,fun(_,schema_committed) ->
        Test ! {committed,self()}, receive never -> ok end
    end]),
    _ = rpc:async_call(B,ekka,force_leave,[C]),
    receive {committed,_} -> ok after 5000 -> ct:fail(no_commit) end,
    ?assertEqual(pending, phase(A,C)),
    ok = ekka_ct:stop_slave(B),
    await(fun() -> phase(A,C) =:= removed end),
    ?assertNot(lists:member(C,rpc:call(A,ekka_mnesia,cluster_nodes,[all]))).

t_schema_replay_before_record(Config) ->
    [A,B,C] = proplists:get_value(nodes, Config),
    ok = stop_clean(A),
    ok = stop_clean(C),
    Test = self(),
    ok = rpc:call(B, meck, new, [ekka_member_removal, [passthrough, no_link]]),
    ok = rpc:call(B, meck, expect, [ekka_member_removal, finish, fun(N, Outcome) ->
        case put(record_attempted, true) of
            undefined ->
                Test ! {before_record, self()},
                receive record -> {error, injected_abort}
                after 15000 -> error(record_not_released)
                end;
            true ->
                ok = meck:passthrough([N, Outcome]),
                {error, lost_commit_reply}
        end
    end]),
    Command = rpc:async_call(B, ekka, force_leave, [C]),
    Worker = receive {before_record, Pid} -> Pid after 5000 -> ct:fail(no_commit) end,
    try
        ?assertEqual(false, rpc:call(B, ekka_member_removal, member, [C])),
        ?assertEqual(pending, phase(B,C)),
        A = ekka_ct:start_slave(node, name(A)),
        ok = rpc:call(A, ekka, start, []),
        [begin
            ?assertEqual(true, rpc:call(N, ekka_member_removal, member, [C])),
            ?assertEqual(pending, phase(N,C)),
            ?assertNot(lists:member(C, rpc:call(N, ekka_mnesia, running_nodes, [])))
        end || N <- [A,B]]
    after
        Worker ! record
    end,
    ?assertEqual({value, ok}, rpc:nb_yield(Command, 5000)),
    ?assertEqual(2, rpc:call(B, meck, num_calls, [ekka_member_removal, finish, [C, schema_committed]])),
    assert_restored_schema_preserves_removal(A, B, C).

t_record_retry_exhausted(Config) ->
    [B,C] = proplists:get_value(nodes, Config),
    ok = rpc:call(B, sys, suspend, [ekka_member_removal]),
    ok = rpc:call(B, meck, new, [ekka_member_removal, [passthrough, no_link]]),
    ok = rpc:call(B, meck, expect, [ekka_member_removal, finish,
                                   fun(_, schema_committed) -> {error, injected_abort} end]),
    ?assertEqual({error, {removal_committed_decision_pending, {error, injected_abort}}},
                 rpc:call(B, ekka, force_leave, [C], 15000)),
    ?assertEqual(4, rpc:call(B, meck, num_calls, [ekka_member_removal, finish, [C, schema_committed]])),
    ?assertEqual(pending, phase(B,C)),
    ?assertEqual([C], rpc:call(C, ekka_mnesia, cluster_nodes, [all])),
    ?assert(ekka:is_running(C, ekka)).

t_join_nested_undef(Config) ->
    [B,C] = proplists:get_value(nodes, Config),
    ok = rpc:call(B, ekka, force_leave, [C]),
    ok = rpc:call(B, meck, new, [ekka_member_removal, [passthrough, no_link]]),
    ok = rpc:call(B, meck, expect, [ekka_member_removal, phase,
                                    fun(N) -> ?MODULE:missing_phase(N) end]),
    ?assertMatch({error, {'EXIT', {undef, [{?MODULE, missing_phase, [C], _} | _]}}},
                 rpc:call(C, ekka, join, [B])),
    ?assertEqual([C], rpc:call(C, ekka_mnesia, cluster_nodes, [all])).

t_duplicate_join_admission(Config) ->
    [B,C] = proplists:get_value(nodes, Config),
    Join = fun() -> rpc:call(C, ekka, join, [B]) end,
    ?assertEqual({error, {already_in_cluster, B}}, Join()),
    ok = rpc:call(B, meck, new, [ekka_member_removal, [passthrough, no_link]]),
    ok = rpc:call(B, meck, expect, [ekka_member_removal, phase, fun(_) -> unavailable end]),
    ?assertEqual({error, removal_table_unavailable}, Join()),
    ok = rpc:call(B, meck, expect, [ekka_member_removal, phase, fun(N) -> ?MODULE:missing_phase(N) end]),
    ?assertMatch({error, {'EXIT', {undef, [{?MODULE, missing_phase, [C], _} | _]}}}, Join()),
    ?assertEqual(lists:sort([B,C]), lists:sort(rpc:call(C, ekka_mnesia, running_nodes, []))),
    ok = ekka_ct:stop_slave(B),
    ?assertEqual({error, {already_in_cluster, B}}, Join()).

t_join_during_removal(Config) ->
    [B,C] = proplists:get_value(nodes, Config),
    Test = self(),
    ok = rpc:call(C, ekka, callback, [prepare, fun(leave) ->
        Test ! {preparing, self()},
        receive proceed -> application:stop(ekka) after 10000 -> error(prepare_not_released) end
    end]),
    Removal = rpc:async_call(B, ekka, force_leave, [C]),
    Finalizer = receive {preparing, Pid} -> Pid after 5000 -> ct:fail(no_prepare) end,
    try
        ?assertEqual(pending, phase(B, C)),
        ?assertEqual({error, {route_cleanup_busy, C}}, rpc:call(C, ekka, join, [B]))
    after
        Finalizer ! proceed
    end,
    ?assertEqual({value, ok}, rpc:nb_yield(Removal, 10000)).

t_isolated_upgrade(Config) ->
    [A,B] = Nodes = proplists:get_value(nodes, Config),
    [ok = stop_clean(N) || N <- [B,A]],
    [begin
        N = ekka_ct:start_slave(node, name(N)),
        ok = rpc:call(N, ekka, start, []),
        ?assertEqual([N], rpc:call(N, mnesia, system_info, [running_db_nodes])),
        ?assertEqual(lists:sort(Nodes), lists:sort(rpc:call(N, mnesia, system_info, [db_nodes]))),
        ?assertEqual(legacy, rpc:call(N, ekka_member_removal, protocol, [])),
        ?assertNot(lists:member(ekka_member_removal, rpc:call(N, mnesia, system_info, [tables]))),
        case N of A -> ok = stop_clean(A); B -> ok end
    end || N <- Nodes],
    A = ekka_ct:start_slave(node, name(A)),
    ok = rpc:call(A, ekka, start, []),
    [enable_callbacks(N) || N <- Nodes],
    await_enabled(A),
    Cookie = rpc:call(A, mnesia, table_info, [ekka_member_removal, cookie]),
    ?assertEqual(Cookie, rpc:call(B, mnesia, table_info, [ekka_member_removal, cookie])),
    [true = rpc:call(N, ekka_member_removal, local_ready, []) || N <- Nodes].

t_foreign_schema_preserved(Config) ->
    [A,B,C] = proplists:get_value(nodes, Config),
    ok = stop_clean(A),
    ok = rpc:call(B, ekka, force_leave, [C]),
    [C] = rpc:call(C, ekka_mnesia, cluster_nodes, [all]),
    Cookie = rpc:call(C, mnesia, table_info, [schema, cookie]),
    {atomic, ok} = rpc:call(C, mnesia, create_table, [standalone_data, [{disc_copies, [C]}]]),
    ok = rpc:call(C, mnesia, dirty_write, [{standalone_data, key, value}]),
    ok = stop_clean(C),
    A = ekka_ct:start_slave(node, name(A)),
    ok = rpc:call(A, ekka, start, []),
    assert_restored_schema_preserves_removal(A,B,C),
    C = ekka_ct:start_slave(node, name(C)),
    ok = rpc:call(C, ekka, start, []),
    Pid = rpc:call(C, erlang, whereis, [ekka_sup]),
    ?assert(is_pid(Pid)),
    ok = rpc:call(C, meck, new, [ekka_mnesia, [passthrough, no_link]]),
    ok = rpc:call(C, meck, expect, [ekka_mnesia, delete_schema, fun() -> {error, foreign_db} end]),
    ?assertEqual(ok, rpc:call(B, ekka, force_leave, [C])),
    ?assertEqual(0, rpc:call(C, meck, num_calls, [ekka_mnesia, delete_schema, []])),
    ?assertEqual(Pid, rpc:call(C, erlang, whereis, [ekka_sup])),
    ?assertEqual(Cookie, rpc:call(C, mnesia, table_info, [schema, cookie])),
    ?assertEqual([{standalone_data, key, value}], rpc:call(C, mnesia, dirty_read, [standalone_data, key])),
    ?assertEqual({removed, false}, rpc:call(B, ekka_removal_worker, outcome, [C])).

t_interrupted_stale_removal(Config) ->
    [A,B,C] = proplists:get_value(nodes, Config),
    ok = stop_clean(A),
    ok = stop_clean(C),
    ok = rpc:call(B, ekka, force_leave, [C]),
    A = ekka_ct:start_slave(node, name(A)),
    ok = rpc:call(A, ekka, start, []),
    assert_restored_schema_preserves_removal(A,B,C),
    Test = self(),
    ok = rpc:call(B, meck, new, [ekka_mnesia, [passthrough, no_link]]),
    ok = rpc:call(B, meck, expect, [ekka_mnesia, del_schema_copy, fun(_) ->
        Test ! {before_delete, self()}, receive never -> ok end
    end]),
    Removal = rpc:async_call(B, ekka, force_leave, [C]),
    Worker = receive {before_delete, Pid} -> Pid after 5000 -> ct:fail(no_delete) end,
    exit(Worker, kill),
    ?assertMatch({value, {error, {removal_interrupted, _}}}, rpc:nb_yield(Removal, 5000)),
    assert_restored_schema_preserves_removal(A,B,C).

t_committed_online_schema_replay(Config) ->
    [A,B,C] = proplists:get_value(nodes, Config),
    ok = stop_clean(A),
    Test = self(),
    ok = rpc:call(B, meck, new, [ekka_leave_finalizer, [passthrough, no_link]]),
    ok = rpc:call(B, meck, expect, [ekka_leave_finalizer, finish, fun(_, removed) ->
        Test ! {before_notify, self()}, receive never -> ok end
    end]),
    Removal = rpc:async_call(B, ekka, force_leave, [C]),
    receive {before_notify, _} -> ok after 5000 -> ct:fail(no_commit) end,
    ?assertEqual({removed, false}, rpc:call(B, ekka_removal_worker, outcome, [C])),
    A = ekka_ct:start_slave(node, name(A)),
    ok = rpc:call(A, ekka, start, []),
    assert_restored_schema_preserves_removal(A,B,C),
    ?assertEqual(no, rpc:call(C, mnesia, system_info, [is_running])),
    ok = ekka_ct:stop_slave(B),
    ?assertMatch({value, {badrpc, _}}, rpc:nb_yield(Removal, 5000)),
    await(fun() -> ekka:is_running(C, ekka) end, 120),
    ?assertEqual([C], rpc:call(C, ekka_mnesia, cluster_nodes, [all])).

t_abort_retry(Config) ->
    [B,C] = proplists:get_value(nodes, Config),
    Cookie = rpc:call(C, mnesia, table_info, [schema, cookie]),
    ok = rpc:call(B, meck, new, [ekka_mnesia, [passthrough, no_link]]),
    ok = rpc:call(B, meck, expect, [ekka_mnesia, del_schema_copy, fun(_) -> {error, injected_abort} end]),
    ok = rpc:call(B, meck, new, [ekka_member_removal, [passthrough, no_link]]),
    ok = rpc:call(B, meck, expect, [ekka_member_removal, finish, fun(N, Outcome) ->
        case put(abort_attempted, true) of
            undefined -> {error, injected_restore_failure};
            true ->
                ok = meck:passthrough([N, Outcome]),
                {error, injected_lost_reply}
        end
    end]),
    ?assertEqual({error, injected_abort}, rpc:call(B, ekka, force_leave, [C], 15000)),
    ?assertEqual(2, rpc:call(B, meck, num_calls, [ekka_member_removal, finish, [C, {aborted, none}]])),
    ?assertEqual(none, phase(B,C)),
    ?assertEqual(Cookie, rpc:call(C, mnesia, table_info, [schema, cookie])),
    ?assert(ekka:is_running(C, ekka)),
    ?assertEqual(running, rpc:call(B, ekka_cluster, status, [C])).

t_late_membership_reconcile(Config) ->
    [B,C] = proplists:get_value(nodes, Config),
    ok = rpc:call(B, sys, suspend, [ekka_member_removal]),
    ok = rpc:call(B, ekka, force_leave, [C]),
    Notice = {reconcile_removed_member, C},
    Member = fun() -> rpc:call(B, ekka_membership, lookup_member, [C]) end,
    Replay = fun() ->
        gen_server:cast({ekka_membership, B}, Notice),
        _ = sys:get_state({ekka_membership, B}),
        Member()
    end,
    ok = rpc:call(C, ekka, join, [B]),
    await(fun() -> case Member() of #member{status = up} -> true; _ -> false end end),
    ?assertEqual(removed, phase(B,C)),
    ?assertMatch(#member{status = up}, Replay()),
    ok = stop_clean(C),
    await(fun() ->
        case Member() of #member{status = down, mnesia = stopped} -> true; _ -> false end
    end),
    ?assertMatch(#member{status = down}, Replay()),
    ok = rpc:call(B, ekka, force_leave, [C]),
    Test = self(),
    Locker = spawn(B, fun() -> lock(C, self(), [B], fun() ->
        Test ! {locked, self()},
        receive release -> ok end
    end) end),
    receive {locked, Locker} -> ok after 5000 -> ct:fail(lock_not_held) end,
    try
        ?assertEqual({removed, false}, rpc:call(B, ekka_removal_worker, outcome, [C])),
        ?assertMatch(#member{status = down}, Replay())
    after
        Locker ! release
    end,
    await(fun() -> Replay() =:= false end),
    ?assertEqual(false, Replay()).

t_partitioned_target(Config) ->
    [B,C] = proplists:get_value(nodes, Config),
    rpc:cast(C, net_kernel, disconnect, [B]),
    await(fun() -> rpc:call(B, ekka_mnesia, running_nodes, []) =:= [B] andalso
                   rpc:call(C, ekka_mnesia, running_nodes, []) =:= [C] end),
    pong = rpc:call(B, net_adm, ping, [C]),
    ?assertEqual({error, partitioned_member}, rpc:call(B, ekka, force_leave, [C])),
    ?assertEqual({none, true}, rpc:call(B, ekka_removal_worker, outcome, [C])).

t_coordinator_leaving(Config) ->
    [A,B,C] = proplists:get_value(nodes, Config),
    Test = self(),
    ok = rpc:call(C, ekka, callback, [prepare, fun(leave) ->
        Test ! {preparing, self()}, receive proceed -> application:stop(ekka) end
    end]),
    First = rpc:async_call(A, ekka, force_leave, [C]),
    Finalizer = receive {preparing, Pid} -> Pid after 5000 -> ct:fail(no_prepare) end,
    try
        ?assertEqual({error, coordinating_removal}, rpc:call(B, ekka, force_leave, [A])),
        ?assertEqual({error, coordinator_leaving}, rpc:call(C, ekka_member_removal, register_pending, [A, make_ref()])),
        ?assertEqual(none, phase(B,A))
    after Finalizer ! proceed end,
    ?assertEqual({value, ok}, rpc:nb_yield(First, 10000)),
    ?assertEqual(removed, phase(B,C)).

t_leave_peer_unavailable(Config) ->
    [A|_] = proplists:get_value(nodes, Config),
    [First,Other] = rpc:call(A, ekka_mnesia, running_nodes, []) -- [A],
    [ok = rpc:call(N, ekka, stop, []) || N <- [First,Other]],
    ?assertEqual({error, removal_coordinator_unavailable}, rpc:call(A, ekka, leave, [])),
    ok = rpc:call(Other, application, start, [ekka]),
    ?assertEqual(ok, rpc:call(A, ekka, leave, [])),
    ?assertEqual(removed, phase(Other,A)).

t_attempt_result(Config) ->
    [A,B] = proplists:get_value(nodes, Config),
    Cookie = rpc:call(A, mnesia, table_info, [schema, cookie]),
    [First,Second] = [make_ref(), make_ref()],
    Result = fun(Id, Schema) -> rpc:call(A, ekka_member_removal, attempt_result, [B,Id,Schema]) end,
    ok = rpc:call(A, ekka_member_removal, register_pending, [B, First]),
    Initiator = node(First),
    ?assertMatch({error, {previous_removal_unconfirmed, #{initiator := Initiator, observer := A}}},
                 rpc:call(A, ekka_removal_worker, admission, [B])),
    ?assertEqual({error, removal_state_changed},
                 rpc:call(A, ekka_member_removal, finish, [B, {aborted, removed}])),
    ?assertEqual(pending, Result(First, Cookie)),
    ok = rpc:call(A, ekka_member_removal, finish, [B, schema_committed]),
    ?assertEqual(removed, Result(First, Cookie)),
    ?assertEqual(unknown, Result(Second, Cookie)),
    ok = rpc:call(A, ekka_member_removal, register_pending, [B, Second]),
    ?assertEqual(unknown, Result(First, Cookie)),
    ?assertEqual(pending, Result(Second, Cookie)),
    ok = rpc:call(A, ekka_member_removal, finish, [B, {aborted, removed}]),
    ?assertEqual(aborted, Result(Second, Cookie)),
    ?assertEqual(unknown, rpc:call(A, ekka_member_removal, pending_initiator, [B])),
    ?assertEqual(unknown, Result(Second, make_ref())).

t_shutdown_during_activation(Config) ->
    [N] = proplists:get_value(nodes, Config),
    Test = self(),
    ok = rpc:call(N, meck, new, [mnesia_schema, [unstick, passthrough, no_link]]),
    ok = rpc:call(N, meck, expect, [mnesia_schema, do_write_table_property, fun
        (ekka_member_removal = Tab, {protocol, enabled} = Prop) ->
            Test ! {activating, self()},
            receive commit -> meck:passthrough([Tab, Prop])
            after 30000 -> error(activation_not_released)
            end;
        (Tab, Prop) -> meck:passthrough([Tab, Prop])
    end]),
    enable_callbacks(N),
    Coordinator = receive {activating, Pid} -> Pid after 5000 -> ct:fail(no_activation) end,
    Maintainer = rpc:call(N, erlang, whereis, [ekka_member_removal]),
    Sup = rpc:call(N, erlang, whereis, [ekka_cluster_sup]),
    Stop = rpc:async_call(N, ekka, stop, []),
    try
        await(fun() ->
            case rpc:call(N, erlang, process_info, [Maintainer, messages]) of
                undefined -> true;
                {messages, Messages} -> lists:member({'EXIT', Sup, shutdown}, Messages)
            end
        end),
        ?assertEqual(true, rpc:call(N, erlang, is_process_alive, [Maintainer])),
        ?assertEqual(timeout, rpc:nb_yield(Stop, 5100))
    after Coordinator ! commit end,
    ?assertEqual({value, ok}, rpc:nb_yield(Stop, 10000)),
    ?assertEqual(enabled, rpc:call(N, ekka_member_removal, protocol, [])),
    ?assertEqual(stopped, rpc:call(N, mnesia, stop, [])).

t_contended_reconciliation(Config) ->
    [A,_] = proplists:get_value(nodes, Config),
    Target = 'offline@localhost',
    Table = ekka_member_removal,
    Test = self(),
    Lock = rpc:async_call(A, mnesia, transaction, [fun() ->
        mnesia:read(Table, Target, write),
        Test ! {locked, self()},
        receive release -> ok after 15000 -> mnesia:abort(lock_not_released) end
    end]),
    Holder = receive {locked, Pid} -> Pid after 5000 -> ct:fail(lock_not_acquired) end,
    try
        ok = rpc:call(A, mnesia, dirty_write, [{Table, {attempt, Target}, {make_ref(), pending}}]),
        ok = rpc:call(A, mnesia, dirty_write, [{Table, Target, pending}]),
        gen_server:cast({Table, A}, reconcile),
        _ = sys:get_state({Table, A}, 3000),
        ?assertEqual(pending, phase(A,Target)),
        %% Shutdown must also interrupt a reconciliation that has not returned yet.
        ok = rpc:call(A, ekka, callback, [removal_lock, fun(_, _, _, _) ->
            Test ! {reconciling, self()},
            receive continue -> ok after 15000 -> error(reconciliation_not_interrupted) end
        end]),
        gen_server:cast({Table, A}, reconcile),
        Maintainer = rpc:call(A, erlang, whereis, [Table]),
        receive {reconciling, Maintainer} -> ok after 3000 -> ct:fail(no_reconciliation) end,
        ?assertEqual(ok, rpc:call(A, ekka, stop, [], 3000))
    after Holder ! release end,
    ?assertEqual({value, {atomic, ok}}, rpc:nb_yield(Lock, 3000)),
    ok = rpc:call(A, ekka, callback, [removal_lock, fun ?MODULE:lock/4]),
    ok = rpc:call(A, application, start, [ekka]),
    await(fun() -> phase(A,Target) =:= removed end).
