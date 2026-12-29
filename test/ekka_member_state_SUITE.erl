-module(ekka_member_state_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").
-include("ekka.hrl").

all() ->
    [t_activation_barriers, t_activation_retry, t_prepared_restart, t_activation_during_autoclean,
     t_member_state_identity, t_single_member_row, t_inventory, t_legacy_identity,
     t_registration_order, t_retained_copy, t_copy_before_removal, t_aborted_online, t_repeated_removal_aborted,
     t_repeated_abort_initiator_down, t_detached_schema,
     t_independent_caller, t_online_guard_worker, t_prepare_busy, t_offline_leaving_event, t_rolling_activation, t_join_legacy_cluster,
     t_delayed_replica, t_last_survivor, t_offline_replica_returns,
     t_stale_pending_repair, t_snapshot_repair_fields, t_old_table_load, t_reconcile_down, t_unknown_abort,
     t_committed_before_record, t_schema_replay_before_record, t_record_retry_exhausted,
     t_leave_retry_exhausted, t_online_snapshot_failed, t_leave_snapshot_failed,
     t_interrupted_snapshot_cleanup, t_delayed_follower,
     t_direct_receipt, t_reconnected_worker, t_conflicting_notification, t_recovery_cleanup_failed,
     t_finalizer_missing_receipt, t_finalizer_aborted, t_permanent_receipt_loss,
     t_join_nested_undef, t_duplicate_join_admission, t_join_during_removal,
     t_replacement, t_fresh_discovery, t_join_cleanup_refused, t_join_marker_failed,
     t_join_before_delete, t_join_after_delete,
     t_join_ram_copy, t_join_disc_copy, t_join_target_snapshot_failed, t_join_local_snapshot_failed,
     t_join_reply_lost, t_join_stale_ack, t_join_reject_history,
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
    Count = case lists:member(Case, [t_activation_barriers, t_activation_during_autoclean,
                                     t_old_table_load, t_delayed_follower, t_retained_copy,
                                     t_finalizer_missing_receipt, t_finalizer_aborted, t_permanent_receipt_loss,
                                     t_rolling_activation,
                                     t_delayed_replica, t_last_survivor, t_offline_replica_returns,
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
                    true = erpc:call(N, code, replace_path, [ekka, filename:join(Old, "ebin")]);
                _ -> ok
            end,
            ok = ekka_autoheal_SUITE:init_app_envs(N),
            case Case of
                t_partitioned_target -> ok = erpc:call(N, application, set_env, [ekka, cluster_autoheal, false]);
                t_activation_during_autoclean when N =:= hd(Nodes) ->
                    ok = erpc:call(N, application, set_env, [ekka, cluster_autoclean, 1500]);
                _ -> ok
            end,
            ok = erpc:call(N, ekka, start, [])
        end || N <- Nodes],
        [A | Peers] = Nodes,
        ToJoin = case Case of
            t_join_legacy_cluster -> [];
            t_fresh_discovery -> [];
            _ -> Peers
        end,
        [ok = erpc:call(N, ekka, join, [A]) || N <- ToJoin],
        case Rolling orelse lists:member(Case, [t_activation_barriers, t_activation_retry, t_prepared_restart, t_legacy_identity,
                                               t_activation_during_autoclean]) of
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
    ok = erpc:call(N, ekka, callback, [membership_guard, fun ?MODULE:guard/3]),
    ok = erpc:call(N, ekka, callback, [removal_lock, fun ?MODULE:lock/4]),
    ok = erpc:call(N, ekka_member_state, ensure_started, []).

guard(N, Targets, Action) ->
    Nodes = lists:usort([node() | Targets ++ ekka_mnesia:running_nodes()]),
    lock(N, self(), Nodes, Action).

lock(N, Owner, Nodes, Action) ->
    case global:trans({{route_cleanup, N}, Owner}, Action, Nodes, 0) of
        aborted -> {error, {route_cleanup_busy, N}};
        Result -> Result
    end.

await_enabled(N) ->
    %% OTP 24 applies schema properties before disc_copies rows during commit.
    await(fun() ->
        erpc:call(N, ekka_member_state, protocol, []) =:= enabled andalso
            erpc:call(N, ekka_member_state, local_decision, [N]) =:= {active, 1}
    end).

await(F) -> await(F, 200).
await(_, 0) -> ct:fail(condition_not_met);
await(F, Left) ->
    case F() of true -> ok; false -> timer:sleep(100), await(F, Left - 1) end.

phase(N, Target) -> erpc:call(N, ekka_member_state, phase, [Target]).

t_online_guard_worker(Config) ->
    [B,C] = proplists:get_value(nodes, Config),
    ok = erpc:call(B, ekka, callback, [membership_guard, fun ?MODULE:guard_in_worker/3]),
    ?assertEqual(ok, erpc:call(B, ekka, force_leave, [C], 15000)),
    ?assertEqual(removed, phase(B,C)),
    ?assertEqual([C], erpc:call(C, ekka_mnesia, cluster_nodes, [all])),
    ?assert(ekka:is_running(C, ekka)).

t_prepare_busy(Config) ->
    [A, C] = proplists:get_value(nodes, Config),
    Guard = fun
        (capture) -> ok;
        ({prepare, Action}) when is_function(Action, 0) -> {error, restart_busy};
        (_) -> error(unexpected_finalization)
    end,
    ok = erpc:call(C, ekka, callback, [leave_operation, Guard]),
    ?assertEqual({error, restart_busy}, erpc:call(A, ekka, force_leave, [C], 5000)),
    ?assertMatch({ok, {ekka_member_state, C, active, 1, {_, aborted}, _}},
                 erpc:call(A, ekka_member_state, lookup, [C])),
    ?assertEqual(none, phase(C, C)),
    ?assert(ekka:is_running(C, ekka)),
    ?assert(lists:member(C, erpc:call(A, mnesia, system_info, [running_db_nodes]))).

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
            Test ! {leaving, ekka_member_state:phase(N), ekka_member_state:member(N),
                    ekka_membership:lookup_member(N)};
        (_) -> ok
    end,
    ok = erpc:call(B, ekka, monitor, [membership, Monitor]),
    ok = ekka_ct:stop_slave(C),
    await(fun() ->
        case erpc:call(B, ekka_membership, lookup_member, [C]) of
            #member{status = down, mnesia = stopped} -> true;
            _ -> false
        end
    end),
    ok = erpc:call(B, ekka, force_leave, [C]),
    gen_server:cast({ekka_member_state, B}, reconcile),
    await(fun() -> erpc:call(B, ekka_membership, lookup_member, [C]) =:= false end),
    receive {leaving, removed, false, false} -> ok after 2000 -> ct:fail(no_leaving_notification) end,
    gen_server:cast({ekka_membership, B}, {reconcile_removed_member, C}),
    _ = sys:get_state({ekka_membership, B}),
    receive {leaving, _, _, _} -> ct:fail(duplicate_leaving_notification) after 0 -> ok end.

t_registration_order(Config) ->
    [A,B] = proplists:get_value(nodes, Config),
    [begin
        ok = erpc:call(First, ekka_member_state, register_pending, [Second, make_ref()]),
        ?assertEqual({error, no_retained_disc_copy}, erpc:call(Second, ekka, force_leave, [First])),
        ?assertEqual(none, phase(Second, First)),
        ?assert(ekka:is_running(First, ekka)),
        ?assertEqual(pending, phase(First, Second)),
        ok = erpc:call(First, ekka_member_state, finish, [Second, {aborted, none}])
    end || {First, Second} <- [{A,B},{B,A}]].

t_retained_copy(Config) ->
    [A,B,D] = proplists:get_value(nodes, Config),
    ok = erpc:call(D, sys, suspend, [ekka_member_state]),
    {atomic, ok} = erpc:call(A, mnesia, del_table_copy, [ekka_member_state,D]),
    ok = erpc:call(A, ekka_member_state, register_pending, [B, make_ref()]),
    ?assertEqual({error, no_retained_disc_copy},
                 erpc:call(B, ekka_member_state, register_pending, [A, make_ref()])),
    ok = erpc:call(A, ekka_member_state, finish, [B, {aborted, none}]),
    ok = erpc:call(D, ekka_member_state, copy, []),
    true = erpc:call(D, ekka_member_state, local_ready, []),
    One = erpc:send_request(D, ekka, force_leave, [A]),
    Two = erpc:send_request(D, ekka, force_leave, [B]),
    ?assertEqual(ok, erpc:receive_response(One)),
    ?assertEqual(ok, erpc:receive_response(Two)),
    ?assertEqual([removed,removed], [phase(D,N) || N <- [A,B]]).

t_copy_before_removal(Config) ->
    [A,C] = proplists:get_value(nodes, Config),
    Table = ekka_member_state,
    Historical = 'removed-before-copy@127.0.0.1',
    ok = erpc:call(A, sys, suspend, [Table]),
    {atomic, ok} = erpc:call(A, mnesia, del_table_copy, [Table, A]),
    ?assertEqual([C], erpc:call(A, mnesia, table_info, [Table, active_replicas])),
    ok = erpc:call(C, mnesia, dirty_write, [{Table, Historical, removed, 2, undefined, #{}}]),
    Test = self(),
    ok = erpc:call(A, meck, new, [mnesia_schema, [unstick, passthrough, no_link]]),
    ok = erpc:call(A, meck, expect, [mnesia_schema, add_table_copy, fun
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
    ok = erpc:call(C, ekka, callback, [prepare, fun(leave) ->
        Test ! {prepared, self()},
        receive proceed -> application:stop(ekka) after 10000 -> error(prepare_not_released) end
    end]),
    Failure = erpc:send_request(A, ekka, force_leave, [C]),
    receive {copy_requested, Worker, false} -> Worker ! fail_copy
    after 5000 -> ct:fail(copy_not_requested_outside_transaction)
    end,
    ?assertEqual({response, {error, no_retained_disc_copy}}, erpc:wait_response(Failure, 5000)),
    ?assertEqual(none, phase(C,C)),
    ?assert(ekka:is_running(C, ekka)),
    ?assertEqual(running, erpc:call(A, ekka_cluster, status, [C])),
    receive {prepared, _} -> ct:fail(prepared_after_failed_copy) after 0 -> ok end,
    Racing = erpc:send_request(A, ekka, force_leave, [C]),
    receive {copy_requested, Copying, false} -> Copying ! pause_after_copy
    after 5000 -> ct:fail(no_concurrent_copy)
    end,
    receive {copy_completed, CopyingPid, {atomic, ok}} ->
        ok = erpc:call(C, ekka_member_state, register_pending, [A, make_ref()]),
        CopyingPid ! finish_copy
    after 5000 -> ct:fail(copy_did_not_complete)
    end,
    ?assertEqual({response, {error, no_retained_disc_copy}}, erpc:wait_response(Racing, 5000)),
    ?assertEqual(none, phase(C,C)),
    ?assertEqual(running, erpc:call(A, ekka_cluster, status, [C])),
    receive {prepared, _} -> ct:fail(prepared_with_departing_replica) after 0 -> ok end,
    ok = erpc:call(C, ekka_member_state, finish, [A, {aborted, none}]),
    {atomic, ok} = erpc:call(A, mnesia, del_table_copy, [Table, A]),
    Success = erpc:send_request(C, ekka, leave, []),
    receive {copy_requested, Retrying, false} ->
        ?assertEqual(none, phase(C,C)),
        Retrying ! proceed_copy
    after 5000 -> ct:fail(copy_not_retried)
    end,
    Finalizer = receive {prepared, Pid} -> Pid after 5000 -> ct:fail(prepare_not_called) end,
    try
        ?assertEqual(pending, phase(A,C)),
        ?assert(erpc:call(A, ekka_member_state, local_ready, [])),
        ?assertEqual(removed, phase(A,Historical))
    after
        Finalizer ! proceed
    end,
    ?assertEqual({response, ok}, erpc:wait_response(Success, 10000)),
    ?assertEqual([A], erpc:call(A, mnesia, table_info, [Table, disc_copies])),
    ?assertEqual(removed, phase(A,C)),
    ?assertEqual(removed, phase(A,Historical)).

application_marker(Dir) ->
    filename:join([Dir, "app_data", "marker"]).

application_file(Node) ->
    File = application_marker(erpc:call(Node, ekka_mnesia, data_dir, [])),
    ok = filelib:ensure_dir(File),
    ok = file:write_file(File, <<"retained">>),
    File.

t_aborted_online(Config) ->
    [A,B] = proplists:get_value(nodes, Config),
    Marker = application_file(B),
    ok = erpc:call(A, meck, new, [ekka_mnesia,[passthrough,no_link]]),
    ok = erpc:call(A, meck, expect, [ekka_mnesia,del_schema_copy,fun(_) -> {error,injected_abort} end]),
    ?assertEqual({error,injected_abort}, erpc:call(A, ekka, force_leave, [B])),
    ?assertEqual(none, phase(A,B)),
    ?assertEqual({ok, <<"retained">>}, file:read_file(Marker)),
    ?assert(ekka:is_running(B, ekka)),
    ?assertEqual(running, erpc:call(A, ekka_cluster, status, [B])).

t_cancel_before_prepare(Config) ->
    [A,C] = proplists:get_value(nodes, Config),
    Marker = application_file(C),
    Sup = erpc:call(C, erlang, whereis, [ekka_sup]),
    ?assert(is_pid(Sup)),
    ok = erpc:call(C, meck, new, [ekka_cluster, [passthrough, no_link]]),
    Verify = fun(Previous) ->
        Check = fun() -> ekka_member_state:phase(C) =:= Previous end,
        ?assertEqual(ignore, erpc:call(A, ekka_cluster, force_leave, [C, Check])),
        ?assertEqual(Previous, phase(A,C)),
        ?assertEqual({ok, <<"retained">>}, file:read_file(Marker)),
        ?assertEqual(true, erpc:call(A, ekka_member_state, member, [C])),
        ?assertEqual(0, erpc:call(C, meck, num_calls, [ekka_cluster, prepare, [leave]])),
        ?assertEqual(Sup, erpc:call(C, erlang, whereis, [ekka_sup]))
    end,
    Verify(none),
    hold_expiry(C),
    ok = erpc:call(A, ekka_member_state, register_pending, [C, make_ref()]),
    ok = erpc:call(A, ekka_member_state, finish, [C, schema_committed]),
    Verify(removed).

t_repeated_removal_aborted(Config) ->
    [A,B,C] = proplists:get_value(nodes, Config),
    Row = restore_without_maintenance(A, B, C),
    ok = erpc:call(B, meck, new, [ekka_mnesia, [passthrough, no_link]]),
    ok = erpc:call(B, meck, expect, [ekka_mnesia, del_schema_copy,
                                    fun(_) -> {error, injected_abort} end]),
    ?assertEqual({error, injected_abort}, erpc:call(B, ekka, force_leave, [C])),
    ?assertEqual([removed, removed], [phase(N, C) || N <- [A,B]]),
    ?assertEqual({ok, Row}, erpc:call(B, ekka_member_state, lookup, [C])),
    ?assertEqual(1, erpc:call(B, meck, num_calls, [ekka_mnesia, del_schema_copy, [C]])).

restore_without_maintenance(A, B, C) ->
    ok = stop_clean(A),
    ok = stop_clean(C),
    ok = erpc:call(B, ekka, force_leave, [C]),
    {ok, {ekka_member_state, C, removed, 2, {_, removed}, _} = Row} =
        erpc:call(B, ekka_member_state, lookup, [C]),
    ok = erpc:call(B, meck, new, [ekka_removal_worker, [passthrough, no_link]]),
    ok = erpc:call(B, meck, expect, [ekka_removal_worker, reconcile, fun
        (N) when N =:= C -> {error, paused};
        (N) -> meck:passthrough([N])
    end]),
    A = ekka_ct:start_slave(node, name(A)),
    ok = erpc:call(A, mnesia, start, []),
    ok = erpc:call(A, mnesia, wait_for_tables, [[ekka_member_state], 10000]),
    [?assertEqual(true, erpc:call(N, ekka_member_state, member, [C])) || N <- [A, B]],
    Row.

t_repeated_abort_initiator_down(Config) ->
    [A,B,C] = proplists:get_value(nodes, Config),
    File = watch_deletion(A, C),
    Test = self(),
    %% Keep the stale instance online until the finalizer has taken responsibility.
    join_hook(C, ekka_member_admission, observe, fun(_, _, _) -> ok end),
    join_hook(C, ekka_cluster, reboot, fun() ->
        Test ! {recovering, self()},
        receive resume -> meck:passthrough([]) after 10000 -> error(no_restart) end
    end),
    ok = erpc:call(A, ekka_member_state, register_pending, [C, make_ref()]),
    ok = erpc:call(A, ekka_member_state, finish, [C, schema_committed]),
    Cookie = erpc:call(C, mnesia, table_info, [schema, cookie]),
    ok = erpc:call(B, ekka, callback, [membership_guard, fun ?MODULE:guard_in_worker/3]),
    ok = erpc:call(B, meck, new, [ekka_mnesia, [passthrough, no_link]]),
    ok = erpc:call(B, meck, expect, [ekka_mnesia, del_schema_copy, fun(N) ->
        pending_after_removal = ekka_member_state:phase(N),
        {error, injected_abort}
    end]),
    ok = erpc:call(B, meck, new, [ekka_member_state, [passthrough, no_link]]),
    ok = erpc:call(B, meck, expect, [ekka_member_state, finish, fun(N, Ref, Outcome) ->
        ok = meck:passthrough([N, Ref, Outcome]),
        case Outcome of
            {aborted, removed} ->
                Test ! old_decision_restored,
                receive never -> ok end;
            _ -> ok
        end
    end]),
    ok = erpc:cast(B, ekka, force_leave, [C]),
    receive old_decision_restored -> ok after 5000 -> ct:fail(no_abort) end,
    ?assertEqual(no, erpc:call(C, mnesia, system_info, [is_running])),
    ?assertEqual(removed, phase(A,C)),
    {ok, {_, C, removed, 2, {Attempt, aborted}, _}} = erpc:call(A, ekka_member_state, lookup, [C]),
    ?assertEqual(aborted, erpc:call(A, ekka_member_state, attempt_result, [C, Attempt, Cookie])),
    ok = ekka_ct:stop_slave(B),
    Recovery = receive {recovering, Pid} -> Pid after 10000 -> ct:fail(no_recovery) end,
    assert_preserved(C, File),
    true = monitor_node(C, true),
    Recovery ! resume,
    receive {nodedown, C} -> ok after 10000 -> ct:fail(stale_member_running) end,
    ?assert(filelib:is_regular(File)),
    ?assertEqual(aborted, erpc:call(A, ekka_member_state, attempt_result, [C, Attempt, Cookie])),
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
        Command = erpc:send_request(A, ekka, force_leave, [B]),
        await(fun() -> phase(A,B) =:= pending end),
        [{undefined,Worker,worker,_}] = erpc:call(A, supervisor, which_children, [ekka_removal_workers]),
        await(fun() -> erpc:call(A, ?MODULE, has_coordinator, [Worker]) end),
        exit(Worker, kill),
        ?assertMatch({error,{removal_interrupted,_}}, erpc:receive_response(Command)),
        await(fun() -> erpc:call(A, supervisor, which_children, [ekka_removal_workers]) =:= [] end),
        ?assertMatch({error,{previous_removal_unconfirmed,_}}, erpc:call(A, ekka, force_leave, [B])),
        ?assertMatch({error,{previous_removal_unconfirmed,_}}, erpc:call(A, ekka_removal_worker, admission, [B])),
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
    ok = erpc:call(B, ekka, callback, [prepare,fun(leave) ->
        Test ! {preparing,self()},
        receive proceed -> application:stop(ekka) end
    end]),
    Caller = spawn(A, fun() -> ekka:force_leave(B) end),
    Finalizer = receive {preparing,P} -> P after 5000 -> ct:fail(prepare) end,
    ?assertEqual(erpc:call(B, erlang, whereis, [init]),
                 element(2,erpc:call(B, erlang, process_info, [Finalizer,group_leader]))),
    exit(Caller, kill),
    Finalizer ! proceed,
    await(fun() -> phase(A,B) =:= removed end),
    await(fun() -> erpc:call(B,ekka_mnesia,cluster_nodes,[all]) =:= [B] andalso ekka:is_running(B,ekka) end).

t_rolling_activation(Config) ->
    [A,B,C] = proplists:get_value(nodes, Config),
    Upgrade = fun(N) ->
        ekka_rolling_upgrade_SUITE:upgrade(N,Config),
        enable_callbacks(N)
    end,
    [begin
        ?assertNot(lists:member(ekka_member_state, erpc:call(N, mnesia, system_info, [tables]))),
        ?assertEqual(undefined, erpc:call(N, erlang, whereis, [ekka_member_state]))
    end || N <- [A, B, C]],
    Upgrade(A),
    await(fun() ->
        lists:member(ekka_member_state, erpc:call(A, mnesia, system_info, [tables])) andalso
            lists:sort(erpc:call(A, mnesia, table_info, [ekka_member_state, disc_copies])) =:=
                lists:sort([A, B, C])
    end),
    ?assertEqual(legacy,erpc:call(A,ekka_member_state,protocol,[])),
    Upgrade(B),
    ?assertEqual(legacy,erpc:call(B,ekka_member_state,protocol,[])),
    stopped = erpc:call(C, mnesia, stop, []),
    ok = erpc:call(A,ekka_member_state,ensure_started,[]),
    ?assertEqual(legacy,erpc:call(A,ekka_member_state,protocol,[])),
    ok = erpc:call(C,mnesia,start,[]),
    ok = erpc:call(C, mnesia, wait_for_tables, [[ekka_member_state], 10000]),
    ok = erpc:call(A, sys, suspend, [ekka_member_state]),
    ok = erpc:call(B, sys, suspend, [ekka_member_state]),
    {atomic, ok} = erpc:call(A, mnesia, del_table_copy, [ekka_member_state, C]),
    ekka_rolling_upgrade_SUITE:upgrade(C, Config),
    ok = erpc:call(C, ekka_cluster_sup, ensure_removal_workers, []),
    ok = erpc:call(C, ekka, callback, [removal_lock, fun ?MODULE:lock/4]),
    ok = erpc:call(C, ekka, callback, [membership_guard, fun ?MODULE:guard/3]),
    Test = self(),
    ok = erpc:call(A, meck, new, [mnesia_schema, [passthrough, unstick, no_link]]),
    ok = erpc:call(A, meck, expect, [mnesia_schema, add_table_copy, fun
        (ekka_member_state, N, disc_copies) when N =:= C ->
            Test ! {copy_requested, self()},
            receive restore_copy -> meck:passthrough([ekka_member_state, N, disc_copies])
            after 10000 -> error(copy_not_released) end;
        (Tab, N, Type) -> meck:passthrough([Tab, N, Type])
    end]),
    ok = erpc:call(A, sys, resume, [ekka_member_state]),
    ok = erpc:call(A, ekka_member_state, ensure_started, []),
    receive {copy_requested, Copy} ->
        ?assertEqual(legacy, erpc:call(A, ekka_member_state, protocol, [])),
        ?assertNot(erpc:call(C, ekka_member_state, local_ready, [])),
        Copy ! restore_copy
    after 5000 -> ct:fail(copy_not_requested) end,
    ok = erpc:call(B, sys, resume, [ekka_member_state]),
    enable_callbacks(C),
    await_enabled(A),
    [true = erpc:call(N,ekka_member_state,local_ready,[]) || N <- [A,B,C]],
    assert_initial([A, B, C]),
    ok = ekka_ct:stop_slave(C),
    ok = erpc:call(A,ekka,force_leave,[C]),
    ?assertEqual(removed,phase(B,C)),
    ok = erpc:call(B,ekka,stop,[]),
    stopped = erpc:call(B,mnesia,stop,[]),
    ok = erpc:call(B,ekka,start,[]),
    ?assertEqual(enabled,erpc:call(B,ekka_member_state,protocol,[])),
    ?assertEqual(removed,phase(B,C)).

t_join_legacy_cluster(Config) ->
    [Old, New, JoiningOld] = proplists:get_value(nodes, Config),
    ekka_rolling_upgrade_SUITE:upgrade(New, Config),
    enable_callbacks(New),
    await_enabled(New),
    ?assertNot(lists:member(ekka_member_state, erpc:call(Old,mnesia,system_info,[tables]))),
    ?assertEqual({error, node_not_in_cluster}, erpc:call(New, ekka, force_leave, [Old])),
    ok = erpc:call(New, ekka, join, [Old]),
    ?assertEqual({error, {already_in_cluster, Old}}, erpc:call(New, ekka, join, [Old])),
    ?assert(ekka:is_running(New, ekka)),
    ?assertEqual(legacy, erpc:call(New,ekka_member_state,protocol,[])),
    ok = erpc:call(JoiningOld, ekka, join, [Old]),
    ok = erpc:call(New, ekka_member_state, ensure_started, []),
    await(fun() ->
        case erpc:call(New,mnesia,table_info,[ekka_member_state,disc_copies]) of
            Copies when is_list(Copies) -> lists:sort(Copies) =:= lists:sort([Old,New,JoiningOld]);
            _ -> false
        end
    end),
    ok = erpc:call(JoiningOld,ekka,leave,[]),
    ?assertEqual(none, phase(New,JoiningOld)),
    ekka_rolling_upgrade_SUITE:upgrade(Old, Config),
    enable_callbacks(Old),
    await_enabled(Old),
    ?assertEqual(none, phase(New,JoiningOld)).

t_last_survivor(Config) ->
    [A, B, C] = Nodes = proplists:get_value(nodes, Config),
    Tab = ekka_member_state,
    Dirs = [{N, erpc:call(N, mnesia, system_info, [directory])} || N <- Nodes],
    Cookie = erpc:call(A, mnesia, table_info, [schema, cookie]),
    ct:pal("Directories ~p, code ~p", [Dirs,
        [{N, erpc:call(N, code, which, [Tab]), erpc:call(N, Tab, module_info, [compile])}
         || N <- [node() | Nodes]]]),
    [Cookie = erpc:call(N, mnesia, table_info, [schema, cookie]) || N <- Nodes],
    ok = stop_clean(A),
    ok = stop_clean(C),
    ok = erpc:call(B, ekka, force_leave, [C]),
    ?assertEqual(removed, phase(B, C)),
    {ok, {Tab, C, removed, 2, {_, removed}, _} = Confirmed} = erpc:call(B, Tab, lookup, [C]),
    ct:pal("Only B running ~p", [replica_info(B)]),
    ok = stop_clean(B),
    Restart = fun(N) ->
        N = restart_vm(N),
        ?assertEqual(proplists:get_value(N, Dirs), erpc:call(N, mnesia, system_info, [directory])),
        erpc:send_request(N, ekka, start, [])
    end,
    StartA = Restart(A),
    await(fun() -> erpc:call(A, mnesia, system_info, [is_running]) =:= yes end),
    ?assertEqual(no_response, erpc:wait_response(StartA, 500)),
    StartB = Restart(B),
    ?assertEqual({response, ok}, erpc:wait_response(StartA, 30000)),
    ?assertEqual({response, ok}, erpc:wait_response(StartB, 30000)),
    [begin
        ?assertEqual(Cookie, erpc:call(N, mnesia, table_info, [schema, cookie])),
        ct:pal("First start ~p, copies ~p", [replica_info(N), replica_lists(N)]),
        ?assertEqual(removed, phase(N, C)),
        ?assertEqual({ok, Confirmed}, erpc:call(N, Tab, lookup, [C])),
        assert_absent(N, C)
    end || N <- [A, B]],
    ok = stop_clean(B),
    await(fun() ->
        [A] =:= erpc:call(A, mnesia, system_info, [running_db_nodes]) andalso
        lists:all(fun(T) -> lists:member(A, erpc:call(A, mnesia, table_info, [T, active_replicas])) end,
                  erpc:call(A, mnesia, system_info, [local_tables]))
    end),
    ok = stop_clean(A),
    ?assertEqual({response, ok}, erpc:wait_response(Restart(A), 30000)),
    ?assertEqual(Cookie, erpc:call(A, mnesia, table_info, [schema, cookie])),
    ?assertEqual(removed, phase(A, C)),
    assert_absent(A, C).

replica_lists(N) ->
    [{T, K, erpc:call(N, mnesia, table_info, [T, K])}
     || T <- erpc:call(N, mnesia, system_info, [tables]),
        K <- [all_nodes, ram_copies, disc_copies, disc_only_copies, active_replicas]].

assert_absent(N, C) ->
    [?assertNot(lists:member(C, erpc:call(N, mnesia, system_info, [K])))
     || K <- [db_nodes, running_db_nodes]],
    ?assertEqual([], [{T, K} || {T, K, Nodes} <- replica_lists(N), lists:member(C, Nodes)]).

t_delayed_replica(Config) ->
    [A,B,C] = proplists:get_value(nodes, Config),
    ok = stop_clean(A),
    ok = stop_clean(C),
    ok = erpc:call(B,ekka,force_leave,[C]),
    ?assertEqual(removed, phase(B,C)),
    ct:pal("Before cold start: ~p", [replica_info(B)]),
    ok = stop_clean(B),
    %% Reuse the same database directories in this test process.
    A = restart_vm(A),
    StartA = erpc:send_request(A,ekka,start,[]),
    await(fun() -> erpc:call(A,mnesia,system_info,[is_running]) =:= yes end),
    ?assertEqual(no_response, erpc:wait_response(StartA, 500)),
    B = restart_vm(B),
    ok = erpc:call(B,ekka,start,[]),
    ok = erpc:receive_response(StartA),
    ct:pal("Cold start: ~p", [[replica_info(N) || N <- [A,B]]]),
    assert_restored_schema_preserves_removal(A, B, C),
    ?assertEqual(removed, phase(A,C)),
    ?assertEqual(enabled, erpc:call(A,ekka_member_state,protocol,[])),
    ok = stop_clean(A),
    ok = stop_clean(B),
    B = restart_vm(B),
    ok = erpc:call(B,ekka,start,[]),
    ?assertEqual(removed,phase(B,C)).

t_offline_replica_returns(Config) ->
    [A,B,C] = proplists:get_value(nodes, Config),
    ok = stop_clean(A),
    ok = stop_clean(C),
    ok = erpc:call(B,ekka,force_leave,[C]),
    ?assertEqual(removed, phase(B,C)),
    ?assertNot(lists:member(C, erpc:call(B,mnesia,system_info,[db_nodes]))),
    A = restart_vm(A),
    ok = erpc:call(A,ekka,start,[]),
    ct:pal("Returning replica with live source: ~p", [[replica_info(N) || N <- [A,B]]]),
    assert_restored_schema_preserves_removal(A, B, C),
    ?assertEqual(removed, phase(A,C)).

assert_restored_schema_preserves_removal(A, B, C) ->
    lists:foreach(fun(N) ->
        %% OTP installs the new schema before updating each table's copy list.
        await(fun() -> erpc:call(N, ekka_member_state, member, [C]) =:= false andalso
                        not lists:any(fun({_, _, Copies}) -> lists:member(C, Copies) end,
                                      replica_lists(N)) end),
        assert_absent(N, C),
        ?assertMatch({ok, {ekka_member_state, C, removed, 2, _, _}},
                     erpc:call(N, ekka_member_state, lookup, [C])),
        ?assertEqual(removed, phase(N, C))
    end, [A, B]).

restart_vm(N) ->
    N = ekka_ct:start_slave(node, name(N)),
    ok = erpc:call(N, ekka, callback, [membership_guard, fun ?MODULE:guard/3]),
    ok = erpc:call(N, ekka, callback, [removal_lock, fun ?MODULE:lock/4]),
    N.

stop_clean(Node) ->
    ok = erpc:call(Node, ekka, stop, []),
    stopped = erpc:call(Node, mnesia, stop, []),
    ekka_ct:stop_slave(Node).

replica_info(N) ->
    {N, erpc:call(N,mnesia,system_info,[directory]),
     erpc:call(N,mnesia,system_info,[db_nodes]),
     erpc:call(N,mnesia,table_info,[ekka_member_state,load_node]),
     erpc:call(N,ekka_member_state,decisions,[])}.

name(N) -> list_to_atom(hd(string:split(atom_to_list(N), "@"))).

%% These tests inject a removed row while deliberately retaining a live schema member.
hold_expiry(Node) ->
    ok = erpc:call(Node, sys, suspend, [ekka_member_state]),
    ok = erpc:call(Node, sys, suspend, [ekka_node_monitor]).

t_reconcile_down(Config) ->
    [A,B] = proplists:get_value(nodes, Config),
    Notice = {reconcile_removed_member,B},
    hold_expiry(B),
    ok = erpc:call(A, sys, suspend, [ekka_member_state]),
    ok = erpc:call(A, mnesia, dirty_write, [{ekka_member_state, B, removed, 2, undefined, #{}}]),
    Member = fun() -> erpc:call(A, ekka_membership, lookup_member, [B]) end,
    Notify = fun() ->
        ok = erpc:call(A,gen_server,cast,[ekka_membership,Notice]),
        _ = erpc:call(A,sys,get_state,[ekka_membership])
    end,
    Up = Member(),
    ?assertMatch(#member{status = up, mnesia = running}, Up),
    Notify(),
    ?assertEqual(Up, Member()),
    ok = ekka_ct:stop_slave(B),
    await(fun() ->
        case Member() of #member{status = down, mnesia = stopped} -> true; _ -> false end
    end),
    Down = Member(),
    Notify(),
    ?assertEqual(Down, Member()),
    ok = erpc:call(A, ekka_member_state, register_pending, [B, make_ref()]),
    ok = erpc:call(A, ekka_mnesia, del_schema_copy, [B]),
    Notify(),
    ?assertEqual(Down, Member()),
    ok = erpc:call(A, ekka_member_state, finish, [B,removed]),
    Notify(),
    ?assertEqual(false, Member()),
    Notify(),
    ?assertEqual(false, Member()).

t_unknown_abort(Config) ->
    [A,B] = proplists:get_value(nodes, Config),
    Test = self(),
    ok = erpc:call(A, meck, new, [ekka_mnesia,[passthrough,no_link]]),
    ok = erpc:call(A, meck, expect, [ekka_mnesia,del_schema_copy,fun(_) ->
        Test ! {lost_result,self()}, receive stop -> exit(kill) end
    end]),
    Cmd = erpc:send_request(A,ekka,force_leave,[B]),
    Worker = receive {lost_result,P} -> P after 5000 -> ct:fail(no_worker) end,
    Worker ! stop,
    ?assertMatch({error,{removal_interrupted,_}}, erpc:receive_response(Cmd)),
    await(fun() -> erpc:call(A, supervisor, which_children, [ekka_removal_workers]) =:= [] end),
    [begin
        ?assertMatch({error,{previous_removal_unconfirmed,#{initiator := A}}}, erpc:call(A,ekka,force_leave,[B])),
        ?assertEqual(pending,phase(A,B)),
        ?assertEqual(no,erpc:call(B,mnesia,system_info,[is_running])),
        ?assertNot(ekka:is_running(B,ekka))
    end || _ <- lists:seq(1,3)],
    ?assertEqual(1,erpc:call(A,meck,num_calls,[ekka_mnesia,del_schema_copy,[B]])).

t_committed_before_record(Config) ->
    [A,B,C] = proplists:get_value(nodes, Config),
    ok = ekka_ct:stop_slave(C),
    Test = self(),
    ok = erpc:call(B,meck,new,[ekka_member_state,[passthrough,no_link]]),
    ok = erpc:call(B,meck,expect,[ekka_member_state,finish,fun(_,_,schema_committed) ->
        Test ! {committed,self()}, receive never -> ok end
    end]),
    ok = erpc:cast(B, ekka, force_leave, [C]),
    receive {committed,_} -> ok after 5000 -> ct:fail(no_commit) end,
    ?assertEqual(pending, phase(A,C)),
    ok = ekka_ct:stop_slave(B),
    await(fun() -> phase(A,C) =:= removed end),
    ?assertNot(lists:member(C,erpc:call(A,ekka_mnesia,cluster_nodes,[all]))).

t_schema_replay_before_record(Config) ->
    [A,B,C] = proplists:get_value(nodes, Config),
    ok = stop_clean(A),
    ok = stop_clean(C),
    Test = self(),
    ok = erpc:call(B, meck, new, [ekka_member_state, [passthrough, no_link]]),
    ok = erpc:call(B, meck, expect, [ekka_member_state, finish, fun(N, Ref, Outcome) ->
        case put(record_attempted, true) of
            undefined ->
                Test ! {before_record, self()},
                receive record -> {error, injected_abort}
                after 15000 -> error(record_not_released)
                end;
            true ->
                ok = meck:passthrough([N, Ref, Outcome]),
                {error, lost_commit_reply}
        end
    end]),
    Command = erpc:send_request(B, ekka, force_leave, [C]),
    Worker = receive {before_record, Pid} -> Pid after 5000 -> ct:fail(no_commit) end,
    try
        ?assertEqual(false, erpc:call(B, ekka_member_state, member, [C])),
        ?assertEqual(pending, phase(B,C)),
        A = restart_vm(A),
        ok = erpc:call(A, ekka, start, []),
        [begin
            ?assertEqual(true, erpc:call(N, ekka_member_state, member, [C])),
            ?assertEqual(pending, phase(N,C)),
            ?assertNot(lists:member(C, erpc:call(N, ekka_mnesia, running_nodes, [])))
        end || N <- [A,B]]
    after
        Worker ! record
    end,
    ?assertEqual({response, ok}, erpc:wait_response(Command, 5000)),
    ?assertEqual(2, erpc:call(B, meck, num_calls, [ekka_member_state, finish, [C, '_', schema_committed]])),
    assert_restored_schema_preserves_removal(A, B, C).

t_record_retry_exhausted(Config) -> unresolved_removal(force, Config).
t_leave_retry_exhausted(Config) -> unresolved_removal(leave, Config).

unresolved_removal(Mode, Config) ->
    [B, C] = proplists:get_value(nodes, Config),
    Test = self(),
    Tab = ekka_member_state,
    File = watch_deletion(B, C),
    ok = erpc:call(B, meck, new, [Tab, [passthrough, no_link]]),
    ok = erpc:call(B, meck, expect, [Tab, finish, fun(_, _, _) -> {error, injected_abort} end]),
    ok = erpc:call(B, meck, expect, [Tab, attempt_result, fun(N, R, Id) ->
        Result = meck:passthrough([N, R, Id]),
        Test ! {query, N, R, Id, Result},
        Result
    end]),
    ?assertEqual({error, {removal_committed_decision_pending, {error, injected_abort}}},
                 remove(Mode, B, C)),
    {ok, Ref} = erpc:call(B, Tab, pending, [C]),
    Id = erpc:call(B, mnesia, table_info, [schema, cookie]),
    ?assertEqual(4, erpc:call(B, meck, num_calls, [Tab, finish, [C, Ref, schema_committed]])),
    ?assertEqual(false, erpc:call(B, Tab, member, [C])),
    receive {query, C, Ref, Id, pending} -> ok after 8000 -> ct:fail(no_recovery) end,
    ?assertMatch(#{cluster_id := Id, target := C, table := #{receipt := #{
                      coordinator := B, attempt := Ref, result := pending}}},
                 erpc:call(B, Tab, diagnostics, [C])),
    ?assertEqual(pending, phase(B, C)),
    assert_preserved(C, File),
    ok = erpc:call(B, meck, delete, [Tab, finish, 3]),
    maintain(B),
    ?assertEqual(removed, erpc:call(B, Tab, attempt_result, [C, Ref, Id])),
    assert_finalized(B, C, Ref, Id).

remove(force, B, C) -> erpc:call(B, ekka, force_leave, [C], 15000);
remove(leave, _, C) -> erpc:call(C, ekka, leave, [], 15000).

watch_deletion(B, C) ->
    Test = self(),
    Dir = erpc:call(C, ekka_mnesia, data_dir, []),
    File = filename:join(Dir, "schema.DAT"),
    ok = erpc:call(C, meck, new, [ekka_mnesia, [passthrough, no_link]]),
    ok = erpc:call(C, meck, expect, [ekka_mnesia, delete_schema, fun() ->
        {ok, Row} = erpc:call(B, ekka_member_state, lookup, [C]),
        Test ! {deleting, Row, filelib:is_regular(File), mnesia:system_info(is_running)},
        meck:passthrough([])
    end]),
    File.

assert_preserved(C, File) ->
    ?assertEqual(pong, net_adm:ping(C)),
    ?assertNot(ekka:is_running(C, ekka)),
    ?assertEqual(no, erpc:call(C, mnesia, system_info, [is_running])),
    ?assert(filelib:is_regular(File)),
    ?assertEqual(0, erpc:call(C, meck, num_calls, [ekka_mnesia, delete_schema, []])).

assert_finalized(B, C, Ref, Id) ->
    receive
        {deleting, {ekka_member_state, C, removed, 2, {Ref, removed}, _}, true, no} -> ok
    after 10000 -> ct:fail(no_confirmed_delete)
    end,
    await(fun() -> ekka:is_running(C, ekka) end),
    ?assertEqual([C], erpc:call(C, ekka_mnesia, cluster_nodes, [all])),
    ?assertNotEqual(Id, erpc:call(C, mnesia, table_info, [schema, cookie])),
    ?assertEqual(1, erpc:call(C, meck, num_calls, [ekka_mnesia, delete_schema, []])),
    ?assertEqual(removed, erpc:call(B, ekka_member_state, attempt_result, [C, Ref, Id])),
    ?assertNotMatch({ok, #{cluster_id := Id}}, erpc:call(C, ekka_member_snapshot, read, [])).

t_interrupted_snapshot_cleanup(Config) ->
    [B, C] = proplists:get_value(nodes, Config),
    Temp = filename:join(erpc:call(C, ekka_mnesia, data_dir, []), "ekka_member_snapshot.tmp"),
    %% Model a snapshot writer stopped after opening the temporary file.
    ok = erpc:call(C, ekka, callback, [prepare, fun(leave) ->
        ok = application:stop(ekka),
        file:write_file(Temp, <<"partial">>)
    end]),
    ok = erpc:call(C, ekka, callback, [reboot, fun() ->
        fresh = ekka_member_snapshot:inspect(),
        ekka:start()
    end]),
    {B, C} = replacement(Config),
    ?assertEqual(removed, phase(B, C)),
    Id = cookie(C),
    ?assertMatch({ok, #{cluster_id := Id, local_generation := 1, joining := false}},
                 erpc:call(C, ekka_member_snapshot, read, [])).

t_online_snapshot_failed(Config) -> snapshot_failed(force, Config).
t_leave_snapshot_failed(Config) -> snapshot_failed(leave, Config).

snapshot_failed(Mode, Config) ->
    [B, C] = proplists:get_value(nodes, Config),
    Id = erpc:call(B, mnesia, table_info, [schema, cookie]),
    _ = watch_deletion(B, C),
    ok = erpc:call(B, meck, new, [ekka_member_snapshot, [passthrough, no_link]]),
    ok = erpc:call(B, meck, expect, [ekka_member_snapshot, observe, fun(Cluster, Ds) ->
        case maps:get(C, Ds, undefined) of
            {removed, 2} -> {error, enospc};
            _ -> meck:passthrough([Cluster, Ds])
        end
    end]),
    {error, {removal_committed_snapshot_failed,
             #{target := C, coordinator := B, attempt := Ref, decision := {removed, 2}, reason := enospc}}} =
        remove(Mode, B, C),
    assert_finalized(B, C, Ref, Id),
    ?assertNotMatch({ok, #{members := #{C := {removed, 2}}}}, erpc:call(B, ekka_member_snapshot, read, [])),
    ?assertMatch(#{table := #{decision := {removed, 2}, receipt := #{attempt := Ref, result := removed}},
                   snapshot := #{decision := D}} when D =/= {removed, 2},
                 erpc:call(B, ekka_member_state, diagnostics, [C])),
    ok = erpc:call(B, meck, unload, [ekka_member_snapshot]),
    maintain(B),
    ?assertMatch({ok, #{members := #{C := {removed, 2}}}}, erpc:call(B, ekka_member_snapshot, read, [])),
    ?assertMatch({ok, {ekka_member_state, C, removed, 2, {Ref, removed}, _}},
                 erpc:call(B, ekka_member_state, lookup, [C])),
    ?assertEqual(1, erpc:call(C, meck, num_calls, [ekka_mnesia, delete_schema, []])).

t_delayed_follower(Config) ->
    [A, B, C] = proplists:get_value(nodes, Config),
    Test = self(),
    [maintain(N) || N <- [A, B]],
    ok = erpc:call(A, meck, new, [ekka_member_snapshot, [passthrough, no_link]]),
    ok = erpc:call(A, meck, expect, [ekka_member_snapshot, observe, fun(Id, Ds) ->
        case maps:get(C, Ds, undefined) of
            {removed, 2} ->
                Test ! {follower, self()},
                receive continue -> {error, enospc} after 15000 -> error(delayed) end;
            _ -> meck:passthrough([Id, Ds])
        end
    end]),
    ok = stop_clean(C),
    Cmd = erpc:send_request(B, ekka, force_leave, [C]),
    Paused = receive {follower, Pid} -> Pid after 5000 -> ct:fail(no_event) end,
    try
        ?assertEqual({response, ok}, erpc:wait_response(Cmd, 5000)),
        ?assertMatch({ok, #{members := #{C := {removed, 2}}}}, erpc:call(B, ekka_member_snapshot, read, [])),
        ?assertMatch({ok, #{members := #{C := {active, 1}}}}, erpc:call(A, ekka_member_snapshot, read, []))
    after Paused ! continue end,
    _ = sys:get_state({ekka_member_state, A}),
    ok = erpc:call(A, meck, unload, [ekka_member_snapshot]),
    await(fun() ->
        {ok, #{members := Decisions}} = erpc:call(A, ekka_member_snapshot, read, []),
        maps:get(C, Decisions) =:= {removed, 2}
    end).

t_join_nested_undef(Config) ->
    [B,C] = proplists:get_value(nodes, Config),
    ok = erpc:call(B, ekka, force_leave, [C]),
    ok = erpc:call(B, meck, new, [ekka_member_state, [passthrough, no_link]]),
    ok = erpc:call(B, meck, expect, [ekka_member_state, phase,
                                    fun(N) -> ?MODULE:missing_phase(N) end]),
    ?assertMatch({error, {join_target_unavailable, B, error,
                          {exception, undef, [{?MODULE, missing_phase, [C], _} | _]}}},
                 erpc:call(C, ekka, join, [B])),
    ?assertEqual([C], erpc:call(C, ekka_mnesia, cluster_nodes, [all])).

t_duplicate_join_admission(Config) ->
    [B,C] = proplists:get_value(nodes, Config),
    Join = fun() -> erpc:call(C, ekka, join, [B]) end,
    ?assertEqual({error, {already_in_cluster, B}}, Join()),
    ok = erpc:call(B, meck, new, [ekka_member_state, [passthrough, no_link]]),
    ok = erpc:call(B, meck, expect, [ekka_member_state, phase, fun(_) -> unavailable end]),
    ?assertEqual({error, removal_table_unavailable}, Join()),
    ok = erpc:call(B, meck, expect, [ekka_member_state, phase, fun(N) -> ?MODULE:missing_phase(N) end]),
    ?assertMatch({error, {'EXIT', {undef, [{?MODULE, missing_phase, [C], _} | _]}}}, Join()),
    ?assertEqual(lists:sort([B,C]), lists:sort(erpc:call(C, ekka_mnesia, running_nodes, []))),
    ok = ekka_ct:stop_slave(B),
    ?assertEqual({error, {already_in_cluster, B}}, Join()).

t_join_during_removal(Config) ->
    [B,C] = proplists:get_value(nodes, Config),
    Test = self(),
    ok = erpc:call(C, ekka, callback, [prepare, fun(leave) ->
        Test ! {preparing, self()},
        receive proceed -> application:stop(ekka) after 10000 -> error(prepare_not_released) end
    end]),
    Removal = erpc:send_request(B, ekka, force_leave, [C]),
    Finalizer = receive {preparing, Pid} -> Pid after 5000 -> ct:fail(no_prepare) end,
    try
        ?assertEqual(pending, phase(B, C)),
        ?assertEqual({error, {route_cleanup_busy, C}}, erpc:call(C, ekka, join, [B]))
    after
        Finalizer ! proceed
    end,
    ?assertEqual({response, ok}, erpc:wait_response(Removal, 10000)).

t_isolated_upgrade(Config) ->
    [A,B] = Nodes = proplists:get_value(nodes, Config),
    [ok = stop_clean(N) || N <- [B,A]],
    [begin
        N = ekka_ct:start_slave(node, name(N)),
        ok = erpc:call(N, ekka, start, []),
        ?assertEqual([N], erpc:call(N, mnesia, system_info, [running_db_nodes])),
        ?assertEqual(lists:sort(Nodes), lists:sort(erpc:call(N, mnesia, system_info, [db_nodes]))),
        ?assertEqual(legacy, erpc:call(N, ekka_member_state, protocol, [])),
        ?assertNot(lists:member(ekka_member_state, erpc:call(N, mnesia, system_info, [tables]))),
        enable_callbacks(N),
        ?assertEqual({ok, cookie(N)}, erpc:call(N, ekka_member_state, legacy_identity, [])),
        ?assertEqual(missing, erpc:call(N, ekka_member_snapshot, read, [])),
        case N of A -> ok = stop_clean(A); B -> ok end
    end || N <- Nodes],
    A = ekka_ct:start_slave(node, name(A)),
    ok = erpc:call(A, ekka, start, []),
    [enable_callbacks(N) || N <- Nodes],
    await_enabled(A),
    Cookie = erpc:call(A, mnesia, table_info, [ekka_member_state, cookie]),
    ?assertEqual(Cookie, erpc:call(B, mnesia, table_info, [ekka_member_state, cookie])),
    [true = erpc:call(N, ekka_member_state, local_ready, []) || N <- Nodes].

t_foreign_schema_preserved(Config) ->
    [A,B,C] = proplists:get_value(nodes, Config),
    ok = stop_clean(A),
    ok = erpc:call(B, ekka, force_leave, [C]),
    [C] = erpc:call(C, ekka_mnesia, cluster_nodes, [all]),
    Cookie = erpc:call(C, mnesia, table_info, [schema, cookie]),
    {atomic, ok} = erpc:call(C, mnesia, create_table, [standalone_data, [{disc_copies, [C]}]]),
    ok = erpc:call(C, mnesia, dirty_write, [{standalone_data, key, value}]),
    ok = stop_clean(C),
    A = restart_vm(A),
    ok = erpc:call(A, ekka, start, []),
    assert_restored_schema_preserves_removal(A,B,C),
    C = ekka_ct:start_slave(node, name(C)),
    ok = erpc:call(C, ekka, start, []),
    Pid = erpc:call(C, erlang, whereis, [ekka_sup]),
    ?assert(is_pid(Pid)),
    ok = erpc:call(C, meck, new, [ekka_mnesia, [passthrough, no_link]]),
    ok = erpc:call(C, meck, expect, [ekka_mnesia, delete_schema, fun() -> {error, foreign_db} end]),
    ?assertEqual({error, node_not_in_cluster}, erpc:call(B, ekka, force_leave, [C])),
    ?assertEqual(0, erpc:call(C, meck, num_calls, [ekka_mnesia, delete_schema, []])),
    ?assertEqual(Pid, erpc:call(C, erlang, whereis, [ekka_sup])),
    ?assertEqual(Cookie, erpc:call(C, mnesia, table_info, [schema, cookie])),
    ?assertEqual([{standalone_data, key, value}], erpc:call(C, mnesia, dirty_read, [standalone_data, key])),
    ?assertEqual({removed, false}, erpc:call(B, ekka_removal_worker, outcome, [C])).

t_interrupted_stale_removal(Config) ->
    [A,B,C] = proplists:get_value(nodes, Config),
    Row = restore_without_maintenance(A, B, C),
    Test = self(),
    ok = erpc:call(B, meck, new, [ekka_mnesia, [passthrough, no_link]]),
    ok = erpc:call(B, meck, expect, [ekka_mnesia, del_schema_copy, fun(_) ->
        Test ! {before_delete, self()}, receive never -> ok end
    end]),
    Removal = erpc:send_request(B, ekka, force_leave, [C]),
    Worker = receive {before_delete, Pid} -> Pid after 5000 -> ct:fail(no_delete) end,
    exit(Worker, kill),
    ?assertMatch({response, {error, {removal_interrupted, _}}}, erpc:wait_response(Removal, 5000)),
    ?assertEqual({ok, Row}, erpc:call(B, ekka_member_state, lookup, [C])),
    ok = erpc:call(B, meck, unload, [ekka_mnesia]),
    ok = erpc:call(B, meck, unload, [ekka_removal_worker]),
    assert_restored_schema_preserves_removal(A, B, C).

t_committed_online_schema_replay(Config) ->
    [A,B,C] = proplists:get_value(nodes, Config),
    ok = stop_clean(A),
    Test = self(),
    ok = erpc:call(B, meck, new, [ekka_leave_finalizer, [passthrough, no_link]]),
    ok = erpc:call(B, meck, expect, [ekka_leave_finalizer, finish, fun(_, {_, _, _, removed}) ->
        Test ! {before_notify, self()}, receive never -> ok end
    end]),
    Removal = erpc:send_request(B, ekka, force_leave, [C]),
    receive {before_notify, _} -> ok after 5000 -> ct:fail(no_commit) end,
    ?assertEqual({removed, false}, erpc:call(B, ekka_removal_worker, outcome, [C])),
    A = restart_vm(A),
    ok = erpc:call(A, ekka, start, []),
    assert_restored_schema_preserves_removal(A,B,C),
    ?assertEqual(no, erpc:call(C, mnesia, system_info, [is_running])),
    ok = ekka_ct:stop_slave(B),
    ?assertError({erpc, noconnection}, erpc:receive_response(Removal, 5000)),
    await(fun() -> ekka:is_running(C, ekka) end, 120),
    ?assertEqual([C], erpc:call(C, ekka_mnesia, cluster_nodes, [all])).

t_abort_retry(Config) ->
    [B,C] = proplists:get_value(nodes, Config),
    Cookie = erpc:call(C, mnesia, table_info, [schema, cookie]),
    ok = erpc:call(B, meck, new, [ekka_mnesia, [passthrough, no_link]]),
    ok = erpc:call(B, meck, expect, [ekka_mnesia, del_schema_copy, fun(_) -> {error, injected_abort} end]),
    ok = erpc:call(B, meck, new, [ekka_member_state, [passthrough, no_link]]),
    ok = erpc:call(B, meck, expect, [ekka_member_state, finish, fun(N, Ref, Outcome) ->
        case put(abort_attempted, true) of
            undefined -> {error, injected_restore_failure};
            true ->
                ok = meck:passthrough([N, Ref, Outcome]),
                {error, injected_lost_reply}
        end
    end]),
    ?assertEqual({error, injected_abort}, erpc:call(B, ekka, force_leave, [C], 15000)),
    ?assertEqual(2, erpc:call(B, meck, num_calls, [ekka_member_state, finish, [C, '_', {aborted, none}]])),
    ?assertEqual(none, phase(B,C)),
    ?assertEqual(Cookie, erpc:call(C, mnesia, table_info, [schema, cookie])),
    ?assert(ekka:is_running(C, ekka)),
    ?assertEqual(running, erpc:call(B, ekka_cluster, status, [C])).

t_late_membership_reconcile(Config) ->
    [B,C] = proplists:get_value(nodes, Config),
    ok = erpc:call(B, ekka, force_leave, [C]),
    Notice = {reconcile_removed_member, C},
    Member = fun() -> erpc:call(B, ekka_membership, lookup_member, [C]) end,
    Replay = fun() ->
        gen_server:cast({ekka_membership, B}, Notice),
        _ = sys:get_state({ekka_membership, B}),
        Member()
    end,
    ok = erpc:call(C, ekka, join, [B]),
    await(fun() -> case Member() of #member{status = up} -> true; _ -> false end end),
    ?assertEqual(none, phase(B,C)),
    ?assertEqual({ok, {ekka_member_state, C, active, 3, undefined, #{}}},
                 erpc:call(B, ekka_member_state, lookup, [C])),
    ?assertMatch(#member{status = up}, Replay()),
    ok = stop_clean(C),
    await(fun() ->
        case Member() of #member{status = down, mnesia = stopped} -> true; _ -> false end
    end),
    ?assertMatch(#member{status = down}, Replay()),
    ok = erpc:call(B, ekka, force_leave, [C]),
    ?assertMatch({ok, {ekka_member_state, C, removed, 4, {_, removed}, _}},
                 erpc:call(B, ekka_member_state, lookup, [C])),
    Test = self(),
    Locker = spawn(B, fun() -> lock(C, self(), [B], fun() ->
        Test ! {locked, self()},
        receive release -> ok end
    end) end),
    receive {locked, Locker} -> ok after 5000 -> ct:fail(lock_not_held) end,
    try
        ?assertEqual({removed, false}, erpc:call(B, ekka_removal_worker, outcome, [C])),
        ?assertMatch(#member{status = down}, Replay())
    after
        Locker ! release
    end,
    await(fun() -> Replay() =:= false end),
    ?assertEqual(false, Replay()).

t_partitioned_target(Config) ->
    [B,C] = proplists:get_value(nodes, Config),
    erpc:cast(C, net_kernel, disconnect, [B]),
    await(fun() -> erpc:call(B, ekka_mnesia, running_nodes, []) =:= [B] andalso
                   erpc:call(C, ekka_mnesia, running_nodes, []) =:= [C] end),
    pong = erpc:call(B, net_adm, ping, [C]),
    ?assertEqual({error, partitioned_member}, erpc:call(B, ekka, force_leave, [C])),
    ?assertEqual({none, true}, erpc:call(B, ekka_removal_worker, outcome, [C])).

t_coordinator_leaving(Config) ->
    [A,B,C] = proplists:get_value(nodes, Config),
    Test = self(),
    ok = erpc:call(C, ekka, callback, [prepare, fun(leave) ->
        Test ! {preparing, self()}, receive proceed -> application:stop(ekka) end
    end]),
    First = erpc:send_request(A, ekka, force_leave, [C]),
    Finalizer = receive {preparing, Pid} -> Pid after 5000 -> ct:fail(no_prepare) end,
    try
        ?assertEqual({error, coordinating_removal}, erpc:call(B, ekka, force_leave, [A])),
        ?assertEqual({error, coordinator_leaving}, erpc:call(C, ekka_member_state, register_pending, [A, make_ref()])),
        ?assertEqual(none, phase(B,A))
    after Finalizer ! proceed end,
    ?assertEqual({response, ok}, erpc:wait_response(First, 10000)),
    ?assertEqual(removed, phase(B,C)).

t_leave_peer_unavailable(Config) ->
    [A|_] = proplists:get_value(nodes, Config),
    [First,Other] = erpc:call(A, ekka_mnesia, running_nodes, []) -- [A],
    [ok = erpc:call(N, ekka, stop, []) || N <- [First,Other]],
    ?assertEqual({error, removal_coordinator_unavailable}, erpc:call(A, ekka, leave, [])),
    ok = erpc:call(Other, application, start, [ekka]),
    ?assertEqual(ok, erpc:call(A, ekka, leave, [])),
    ?assertEqual(removed, phase(Other,A)).

t_attempt_result(Config) ->
    [A,B] = proplists:get_value(nodes, Config),
    Cookie = erpc:call(A, mnesia, table_info, [schema, cookie]),
    [First,Second] = [make_ref(), make_ref()],
    Result = fun(Id, Schema) -> erpc:call(A, ekka_member_state, attempt_result, [B,Id,Schema]) end,
    ok = erpc:call(A, ekka_member_state, register_pending, [B, First]),
    Initiator = node(First),
    ?assertMatch({error, {previous_removal_unconfirmed, #{initiator := Initiator, observer := A}}},
                 erpc:call(A, ekka_removal_worker, admission, [B])),
    ?assertEqual({error, removal_state_changed},
                 erpc:call(A, ekka_member_state, finish, [B, {aborted, removed}])),
    ?assertEqual(pending, Result(First, Cookie)),
    hold_expiry(B),
    ok = erpc:call(A, ekka_member_state, finish, [B, schema_committed]),
    ?assertEqual(removed, Result(First, Cookie)),
    ?assertEqual(unknown, Result(Second, Cookie)),
    ok = erpc:call(A, ekka_member_state, register_pending, [B, Second]),
    ?assertEqual(unknown, Result(First, Cookie)),
    ?assertEqual(pending, Result(Second, Cookie)),
    ok = erpc:call(A, ekka_member_state, finish, [B, {aborted, removed}]),
    ?assertEqual(aborted, Result(Second, Cookie)),
    ?assertEqual(unknown, erpc:call(A, ekka_member_state, pending_initiator, [B])),
    ?assertEqual(unknown, Result(Second, make_ref())).

t_shutdown_during_activation(Config) ->
    [N] = proplists:get_value(nodes, Config),
    Test = self(),
    ok = erpc:call(N, meck, new, [mnesia_schema, [unstick, passthrough, no_link]]),
    ok = erpc:call(N, meck, expect, [mnesia_schema, do_write_table_property, fun
        (ekka_member_state = Tab, {protocol, enabled} = Prop) ->
            Test ! {activating, self()},
            receive commit -> meck:passthrough([Tab, Prop])
            after 30000 -> error(activation_not_released)
            end;
        (Tab, Prop) -> meck:passthrough([Tab, Prop])
    end]),
    enable_callbacks(N),
    Coordinator = receive {activating, Pid} -> Pid after 5000 -> ct:fail(no_activation) end,
    Maintainer = erpc:call(N, erlang, whereis, [ekka_member_state]),
    Sup = erpc:call(N, erlang, whereis, [ekka_cluster_sup]),
    Stop = erpc:send_request(N, ekka, stop, []),
    try
        await(fun() ->
            case erpc:call(N, erlang, process_info, [Maintainer, messages]) of
                undefined -> true;
                {messages, Messages} -> lists:member({'EXIT', Sup, shutdown}, Messages)
            end
        end),
        ?assertEqual(true, erpc:call(N, erlang, is_process_alive, [Maintainer])),
        ?assertEqual(no_response, erpc:wait_response(Stop, 5100))
    after Coordinator ! commit end,
    ?assertEqual({response, ok}, erpc:wait_response(Stop, 10000)),
    ?assertEqual(enabled, erpc:call(N, ekka_member_state, protocol, [])),
    ?assertEqual(stopped, erpc:call(N, mnesia, stop, [])).

t_contended_reconciliation(Config) ->
    [A,_] = proplists:get_value(nodes, Config),
    Target = 'offline@localhost',
    Table = ekka_member_state,
    Test = self(),
    Lock = erpc:send_request(A, mnesia, transaction, [fun() ->
        mnesia:read(Table, Target, write),
        Test ! {locked, self()},
        receive release -> ok after 15000 -> mnesia:abort(lock_not_released) end
    end]),
    Holder = receive {locked, Pid} -> Pid after 5000 -> ct:fail(lock_not_acquired) end,
    try
        ok = erpc:call(A, mnesia, dirty_write, [{Table, Target, active, 1, {make_ref(), pending}, #{}}]),
        gen_server:cast({Table, A}, reconcile),
        _ = sys:get_state({Table, A}, 3000),
        ?assertEqual(pending, phase(A,Target)),
        %% Shutdown must also interrupt a reconciliation that has not returned yet.
        ok = erpc:call(A, ekka, callback, [removal_lock, fun(_, _, _, _) ->
            Test ! {reconciling, self()},
            receive continue -> ok after 15000 -> error(reconciliation_not_interrupted) end
        end]),
        gen_server:cast({Table, A}, reconcile),
        Maintainer = erpc:call(A, erlang, whereis, [Table]),
        receive {reconciling, Maintainer} -> ok after 3000 -> ct:fail(no_reconciliation) end,
        ?assertEqual(ok, erpc:call(A, ekka, stop, [], 3000))
    after Holder ! release end,
    ?assertEqual({response, {atomic, ok}}, erpc:wait_response(Lock, 3000)),
    ok = erpc:call(A, ekka, callback, [removal_lock, fun ?MODULE:lock/4]),
    ok = erpc:call(A, application, start, [ekka]),
    await(fun() -> phase(A,Target) =:= removed end).

t_member_state_identity(Config) ->
    [A, B] = Nodes = proplists:get_value(nodes, Config),
    [assert_server(N) || N <- Nodes],
    ok = stop_clean(B),
    B = restart_vm(B),
    ok = erpc:call(B, ekka, start, []),
    enable_callbacks(B),
    assert_server(B),
    assert_server(A).

assert_server(N) ->
    Tab = ekka_member_state,
    ok = erpc:call(N, Tab, ensure_started, []),
    Pid = erpc:call(N, erlang, whereis, [Tab]),
    ?assert(is_pid(Pid)),
    Children = erpc:call(N, supervisor, which_children, [ekka_cluster_sup]),
    ?assertEqual([{Tab, Pid, worker, [Tab]}], [Child || {Id, _, _, _} = Child <- Children, Id =:= Tab]),
    ?assertMatch({ok, #{shutdown := infinity}}, erpc:call(N, supervisor, get_childspec, [ekka_cluster_sup, Tab])),
    ?assertEqual(undefined, erpc:call(N, erlang, whereis, [ekka_member_removal])),
    ?assertNot(lists:member(ekka_member_removal, erpc:call(N, mnesia, system_info, [tables]))),
    [begin
        ?assertEqual(Expected, erpc:call(N, mnesia, table_info, [Tab, Item]))
    end || {Item, Expected} <- [{type, set}, {record_name, Tab}, {storage_type, disc_copies},
                                {local_content, false}, {attributes, [node, state, generation, attempt, extra]}]].

t_inventory(Config) ->
    [A, B] = proplists:get_value(nodes, Config),
    Id = erpc:call(A, mnesia, table_info, [schema, cookie]),
    Members = #{A => {active, 1}, B => {active, 1}},
    await_inventory(A, Id, Members, []),
    ?assertNot(erpc:call(A, ekka_mnesia, initial_schema, [])),
    hold_expiry(B),
    ok = erpc:call(A, ekka_member_state, register_pending, [B, make_ref()]),
    ?assertEqual(unconfirmed, erpc:call(A, ekka_member_state, inventory, [])),
    ?assertEqual({error, unconfirmed_membership}, erpc:call(A, ekka_member_state, legacy_identity, [])).

t_legacy_identity(Config) ->
    [A, B] = proplists:get_value(nodes, Config),
    Read = fun() -> erpc:call(A, ekka_member_state, legacy_identity, []) end,
    ?assertEqual({error, unconfirmed_membership}, Read()),
    enable_callbacks(A),
    maintain(A),
    Id = cookie(A),
    {ok, Snapshot} = erpc:call(A, ekka_member_snapshot, read, []),
    ?assertEqual({ok, Id}, Read()),
    ok = erpc:call(A, meck, new, [ekka_member_snapshot, [passthrough, no_link]]),
    [begin
        ok = erpc:call(A, meck, expect, [ekka_member_snapshot, read, 0, Result]),
        ?assertEqual(Expected, Read())
    end || {Result, Expected} <- [
        {missing, {ok, Id}},
        {{error, eacces}, {error, membership_unavailable}},
        {{ok, Snapshot#{joining := true}}, {error, incomplete_join}},
        {{ok, Snapshot#{cluster_id := other}}, {error, conflicting_member_decisions}},
        {{ok, Snapshot#{local_generation := 3}}, {error, conflicting_member_decisions}},
        {{ok, Snapshot#{members := #{B => {removed, 2}}}}, {error, conflicting_member_decisions}}
    ]],
    ok = erpc:call(A, meck, unload, [ekka_member_snapshot]),
    ok = erpc:call(A, mnesia, dirty_write, [{ekka_member_state, B, active, 1, {make_ref(), pending}, #{}}]),
    ?assertEqual({error, conflicting_member_decisions}, Read()).

await_inventory(Node, Id, Members, Rejoining) ->
    Expected = {ok, #{cluster_id => Id, members => Members, rejoining => Rejoining}},
    await(fun() -> erpc:call(Node, ekka_member_state, inventory, []) =:= Expected end).

t_single_member_row(Config) ->
    [A, B] = Nodes = proplists:get_value(nodes, Config),
    Tab = ekka_member_state,
    assert_server(A),
    ?assertEqual(lists:sort(Nodes), lists:sort(erpc:call(A, mnesia, dirty_all_keys, [Tab]))),
    ?assertEqual(none, phase(A, absent)),
    ?assertEqual(missing, erpc:call(A, Tab, lookup, [absent])),
    ?assertEqual({ok, []}, erpc:call(A, Tab, decisions, [])),
    ?assertEqual({ok, {Tab, B, active, 1, undefined, #{}}}, erpc:call(A, Tab, lookup, [B])),
    Extra = #{unrelated => true},
    Test = self(),
    Observer = spawn_link(A, fun() ->
        {ok, _} = mnesia:subscribe({table, Tab, simple}),
        Test ! subscribed,
        relay_writes(Test)
    end),
    receive subscribed -> ok after 3000 -> ct:fail(no_subscription) end,
    Assert = fun(State, Gen, Attempt, Phase) ->
        Row = {Tab, B, State, Gen, Attempt, Extra},
        receive {write, Actual} -> ?assertEqual(Row, Actual) after 3000 -> ct:fail({missing_write, Row}) end,
        ?assertEqual([Row], erpc:call(A, mnesia, dirty_read, [Tab, B])),
        ?assertEqual(lists:sort(Nodes), lists:sort(erpc:call(A, mnesia, dirty_all_keys, [Tab]))),
        ?assertEqual(Phase, phase(A, B)),
        View = case Phase of none -> []; _ -> [{Tab, B, Phase}] end,
        ?assertEqual({ok, View}, erpc:call(A, Tab, decisions, []))
    end,
    ok = erpc:call(A, mnesia, dirty_write, [{Tab, B, active, 1, undefined, Extra}]),
    Assert(active, 1, undefined, none),
    [R1, R2, R3, R4] = [make_ref() || _ <- lists:seq(1, 4)],
    Begin = fun(R) -> erpc:call(A, Tab, register_pending, [B, R]) end,
    End = fun(R, Outcome) -> erpc:call(A, Tab, finish, [B, R, Outcome]) end,
    ok = Begin(R1),
    Assert(active, 1, {R1, pending}, pending),
    ok = End(R1, {aborted, none}),
    Assert(active, 1, {R1, aborted}, none),
    ok = Begin(R2),
    Assert(active, 1, {R2, pending}, pending),
    ?assertEqual({error, previous_removal_pending}, Begin(R3)),
    ?assertEqual({error, removal_state_changed}, End(R1, schema_committed)),
    hold_expiry(B),
    ok = End(R2, schema_committed),
    Assert(removed, 2, {R2, removed}, removed),
    ?assertEqual({error, removal_state_changed}, End(R2, schema_committed)),
    ok = Begin(R3),
    Assert(removed, 2, {R3, pending}, pending_after_removal),
    ok = End(R3, {aborted, removed}),
    Assert(removed, 2, {R3, aborted}, removed),
    ok = Begin(R4),
    Assert(removed, 2, {R4, pending}, pending_after_removal),
    ok = End(R4, schema_committed),
    Assert(removed, 2, {R4, removed}, removed),
    Observer ! stop.

relay_writes(Test) ->
    receive
        {mnesia_table_event, {write, Row, _}} -> Test ! {write, Row}, relay_writes(Test);
        stop -> ok
    end.

activation_notice(Id, Members) ->
    {ok, Test} = application:get_env(ekka, activation_test),
    Test ! {activated, self(), Id, Members},
    receive release -> ok after 10000 -> error(activation_callback_timeout) end.

t_activation_barriers(Config) ->
    [A, B, C] = Nodes = proplists:get_value(nodes, Config),
    [begin
        ok = erpc:call(N, application, set_env, [ekka, activation_test, self()]),
        ok = erpc:call(N, ekka, callback, [membership_enabled, fun ?MODULE:activation_notice/2])
    end || N <- Nodes],
    Temp = filename:join(erpc:call(A, ekka_mnesia, data_dir, []), "ekka_member_snapshot.tmp"),
    ok = file:make_dir(Temp),
    enable_callbacks(A),
    enable_callbacks(B),
    maintain(A),
    ?assertEqual(false, erpc:call(A, ekka_member_state, protocol_ready, [])),
    ?assertMatch(#{protocol := legacy, activation_blockers := [A], snapshot := missing},
                 erpc:call(A, ekka_member_state, diagnostics, [A])),
    ?assertEqual(missing, erpc:call(A, ekka_member_snapshot, read, [])),
    ok = file:del_dir(Temp),
    maintain(A),
    await(fun() -> erpc:call(B, ekka_member_state, protocol_ready, []) =:= true end),
    Prepared = erpc:call(A, ekka_member_snapshot, read, []),
    ?assertMatch({ok, #{local_generation := 1, members := M}} when map_size(M) =:= 0, Prepared),
    File = filename:join(erpc:call(C, ekka_mnesia, data_dir, []), "ekka_member_snapshot"),
    Parent = self(),
    ok = erpc:call(C, meck, new, [file, [unstick, passthrough, no_link]]),
    ok = erpc:call(C, meck, expect, [file, rename, fun(From, To) ->
        case To =:= File andalso put(pause_first_snapshot, true) =:= undefined of
            true ->
                Parent ! {renaming, self()},
                receive release -> ok after 15000 -> error(rename_timeout) end;
            _ -> ok
        end,
        meck:passthrough([From, To])
    end]),
    enable_callbacks(C),
    Server = receive {renaming, P} -> P after 10000 -> ct:fail(no_rename) end,
    try
        maintain(A),
        ?assertMatch(#{protocol := legacy, activation_blockers := [C], maintenance := true,
                       snapshot := #{local_generation := 1, decision := unknown}},
                     erpc:call(A, ekka_member_state, diagnostics, [A])),
        ?assertMatch(#{protocol := legacy, activation_blockers := unknown, snapshot := missing},
                     erpc:call(C, ekka_member_state, diagnostics, [A])),
        ?assertEqual(Prepared, erpc:call(A, ekka_member_snapshot, read, [])),
        ?assertEqual({error, enoent}, file:read_file(File)),
        assert_legacy(Nodes)
    after Server ! release end,
    await_enabled(A),
    ok = erpc:call(C, meck, unload, [file]),
    Id = cookie(A),
    Members = lists:sort(Nodes),
    Worker = receive {activated, Pid, Id, Members} -> Pid after 3000 -> ct:fail(no_activation) end,
    try
        ?assertNotEqual(Worker, erpc:call(node(Worker), erlang, whereis, [ekka_member_state])),
        [maintain(N) || N <- Nodes],
        assert_initial(Nodes),
        receive {activated, _, _, _} -> ct:fail(repeated_activation) after 200 -> ok end
    after Worker ! release end.

t_activation_during_autoclean(Config) ->
    [A,B,C] = proplists:get_value(nodes, Config),
    Test = self(),
    [enable_callbacks(N) || N <- [A,B]],
    join_hook(A, ekka_mnesia, remove_from_cluster, fun(N) ->
        ok = meck:passthrough([N]),
        Test ! {removed_legacy, N, self()},
        receive release -> ok after 15000 -> error(no_release) end
    end),
    ok = stop_clean(C),
    Cleaner = receive {removed_legacy, C, Pid} -> Pid after 10000 -> error(no_autoclean) end,
    try
        ?assertEqual(false, erpc:call(A, ekka_member_state, member, [C])),
        [maintain(N) || N <- [A,B]],
        ?assertMatch(#{activation_blockers := []}, erpc:call(B, ekka_member_state, diagnostics, [C])),
        assert_legacy([A,B])
    after Cleaner ! release end,
    _ = erpc:call(A, ekka_node_monitor, partitions, []),
    maintain(B),
    await_enabled(B),
    assert_initial([A,B]).

t_prepared_restart(Config) ->
    [A,B] = Nodes = proplists:get_value(nodes, Config),
    join_hook(A, ekka_member_snapshot, observe, fun(_, _) -> {error, enospc} end),
    [enable_callbacks(N) || N <- Nodes],
    await_enabled(A),
    Id = cookie(A),
    ?assertMatch({ok, #{cluster_id := Id, local_generation := 1, members := M}}
                 when map_size(M) =:= 0, erpc:call(A, ekka_member_snapshot, read, [])),
    ok = stop_clean(A),
    A = restart_vm(A),
    ok = erpc:call(A, ekka, start, []),
    assert_initial(Nodes),
    await(fun() ->
        case erpc:call(A, ekka_member_snapshot, read, []) of
            {ok, #{cluster_id := Id, members := #{A := {active, 1}, B := {active, 1}}}} -> true;
            _ -> false
        end
    end).

t_activation_retry(Config) ->
    [A, B] = Nodes = proplists:get_value(nodes, Config),
    Test = self(),
    [begin
        ok = erpc:call(N, meck, new, [mnesia_schema, [unstick, passthrough, no_link]]),
        ok = erpc:call(N, meck, expect, [mnesia_schema, do_write_table_property, fun(T, Prop) ->
            ok = meck:passthrough([T, Prop]),
            Test ! {precommit, lists:sort(mnesia:all_keys(T)), Prop},
            mnesia:abort(injected)
        end]),
        enable_callbacks(N)
    end || N <- Nodes],
    receive
        {precommit, Keys, {protocol, enabled}} -> ?assertEqual(lists:sort(Nodes), Keys)
    after 10000 -> ct:fail(no_activation)
    end,
    [maintain(N) || N <- Nodes],
    assert_legacy(Nodes),
    [ok = erpc:call(N, meck, unload, [mnesia_schema]) || N <- Nodes],
    Change = erpc:send_request(B, ekka_member_state, legacy_operation, [[B], fun() ->
        Test ! {legacy_change, self()},
        receive complete -> ok after 10000 -> error(operation_timeout) end
    end]),
    Owner = receive {legacy_change, P} -> P after 5000 -> ct:fail(missing_operation) end,
    try
        maintain(A),
        assert_legacy(Nodes),
        ok = erpc:call(A, meck, new, [mnesia_schema, [unstick, passthrough, no_link]]),
        ok = erpc:call(A, meck, expect, [mnesia_schema, schema_transaction, fun(F) ->
            {atomic, ok} = meck:passthrough([F]),
            Test ! activation_committed,
            {aborted, lost_reply}
        end])
    after Owner ! complete end,
    ?assertEqual(ok, erpc:receive_response(Change)),
    maintain(A),
    receive activation_committed -> ok after 3000 -> ct:fail(missing_commit) end,
    [maintain(N) || N <- Nodes],
    ?assertEqual(1, erpc:call(A, meck, num_calls, [mnesia_schema, schema_transaction, 1])),
    assert_initial(Nodes).

maintain(Node) ->
    ok = erpc:call(Node, ekka_member_state, ensure_started, []),
    _ = sys:get_state({ekka_member_state, Node}, 10000),
    ok.

assert_legacy(Nodes) ->
    [begin
        ?assertEqual(legacy, erpc:call(N, ekka_member_state, protocol, [])),
        ?assertEqual({ok, []}, erpc:call(N, ekka_member_state, rows, []))
    end || N <- Nodes].

assert_initial([First | _] = Nodes) ->
    Id = erpc:call(First, mnesia, table_info, [schema, cookie]),
    Expected = lists:sort([{ekka_member_state, N, active, 1, undefined, #{}} || N <- Nodes]),
    [begin
        await_enabled(N),
        ?assertMatch({ok, #{cluster_id := Id, node := N, local_generation := 1, joining := false}},
                     erpc:call(N, ekka_member_snapshot, read, [])),
        await(fun() ->
            {ok, Actual} = erpc:call(N, ekka_member_state, rows, []),
            lists:sort(Actual) =:= Expected
        end),
        assert_server(N)
    end || N <- Nodes].

t_direct_receipt(Config) ->
    [B, C] = proplists:get_value(nodes, Config),
    File = watch_deletion(B, C),
    Test = self(),
    ok = erpc:call(B, meck, new, [ekka_leave_finalizer, [passthrough, no_link]]),
    ok = erpc:call(B, meck, expect, [ekka_leave_finalizer, finish, fun(Pid, {N, Id, R, removed} = Receipt) ->
        [begin
            ?assertEqual({error, mismatched_removal}, meck:passthrough([Pid, Wrong]))
        end || Wrong <- [{N, Id, make_ref(), removed}, {N, other, R, removed}, {B, Id, R, removed}, removed]],
        Test ! {before_finish, self(), Pid, Receipt},
        receive proceed -> meck:passthrough([Pid, Receipt]) after 10000 -> error(finalizer_timeout) end
    end]),
    Cmd = erpc:send_request(B, ekka, force_leave, [C]),
    receive
        {before_finish, Worker, Pid, {C, Cookie, Ref, removed} = Receipt} ->
            ?assertEqual({error, mismatched_removal}, ekka_leave_finalizer:finish(Pid, Receipt)),
            assert_preserved(C, File),
            Worker ! proceed,
            ?assertEqual({response, ok}, erpc:wait_response(Cmd, 10000)),
            assert_finalized(B, C, Ref, Cookie)
    after 10000 -> ct:fail(no_finalizer)
    end.

pause_notification(B, C) ->
    Test = self(),
    join_hook(B, ekka_leave_finalizer, finish, fun(Pid, {N, Id, _, removed} = Receipt) ->
        Test ! {notification, self(), Pid, Receipt},
        receive
            wrong_attempt ->
                {error, mismatched_removal} = meck:passthrough([Pid, {N, Id, make_ref(), removed}]),
                Test ! rejected,
                receive proceed -> ok after 10000 -> error(no_notification_release) end;
            proceed -> ok
        after 30000 -> error(no_notification_release)
        end,
        meck:passthrough([Pid, Receipt])
    end),
    Cmd = erpc:send_request(B, ekka, force_leave, [C]),
    receive
        {notification, Worker, Pid, {C, Id, Ref, removed}} -> {Cmd, Worker, Pid, Id, Ref}
    after 10000 -> ct:fail(no_notification)
    end.

t_reconnected_worker(Config) ->
    [B, C] = proplists:get_value(nodes, Config),
    File = watch_deletion(B, C),
    {Cmd, Worker, Pid, Id, Ref} = pause_notification(B, C),
    %% Repair restores the decision, but not this attempt's receipt.
    maintain(B),
    Tab = ekka_member_state,
    ok = erpc:call(B, mnesia, dirty_write, [{Tab, C, active, 1, undefined, #{}}]),
    await(fun() -> erpc:call(B, Tab, lookup, [C]) =:= {ok, {Tab, C, removed, 2, undefined, #{}}} end),
    Test = self(),
    join_hook(B, Tab, attempt_result, fun(N, R, Cookie) ->
        Result = meck:passthrough([N, R, Cookie]),
        Test ! {query, N, R, Cookie, Result},
        Result
    end),
    true = erpc:call(B, erlang, disconnect_node, [C]),
    receive {query, C, Ref, Id, unknown} -> ok after 12000 -> ct:fail(no_query) end,
    %% The right receipt from another process is insufficient.
    ?assertEqual({error, mismatched_removal},
                 erpc:call(C, ekka_leave_finalizer, finish, [Pid, {C, Id, Ref, removed}], 5000)),
    Worker ! wrong_attempt,
    receive rejected -> ok after 5000 -> ct:fail(wrong_attempt) end,
    assert_preserved(C, File),
    Worker ! proceed,
    ?assertEqual({response, ok}, erpc:wait_response(Cmd, 10000)),
    receive {deleting, {Tab, C, removed, 2, undefined, _}, true, no} -> ok
    after 5000 -> ct:fail(no_delete)
    end,
    ?assertEqual(1, erpc:call(C, meck, num_calls, [ekka_mnesia, delete_schema, []])),
    ?assertEqual([C], erpc:call(C, ekka_mnesia, cluster_nodes, [all])),
    ?assertNotEqual(Id, cookie(C)).

t_conflicting_notification(Config) ->
    [B, C] = proplists:get_value(nodes, Config),
    File = watch_deletion(B, C),
    {Cmd, Worker, Pid, Id, Ref} = pause_notification(B, C),
    Test = self(),
    join_hook(B, ekka_member_state, attempt_result, fun(N, R, Cookie) ->
        Test ! {query, N, R, Cookie, self()},
        receive conflict -> aborted after 3000 -> unknown end
    end),
    true = erpc:call(B, erlang, disconnect_node, [C]),
    Query = receive {query, C, Ref, Id, Q} -> Q after 12000 -> ct:fail(no_query) end,
    Worker ! proceed,
    await(fun() ->
        {messages, Messages} = erpc:call(C, erlang, process_info, [Pid, messages]),
        lists:keymember({finish, {C, Id, Ref, removed}}, 1, Messages)
    end, 20),
    Query ! conflict,
    ?assertEqual({response, {error, {removed, ok, {error, conflicting_removal_receipts}}}},
                 erpc:wait_response(Cmd, 5000)),
    assert_preserved(C, File),
    ?assert(erpc:call(C, erlang, is_process_alive, [Pid])).

t_recovery_cleanup_failed(Config) ->
    [B, C] = proplists:get_value(nodes, Config),
    File = watch_deletion(B, C),
    {Cmd, Worker, Pid, Id, Ref} = pause_notification(B, C),
    Dir = filename:dirname(File),
    Leftover = filename:join(Dir, "leftover.data"),
    ok = file:write_file(Leftover, <<"keep">>),
    Test = self(),
    Filter = fun
        (#{level := error, msg := {"Removal cleanup failed" ++ _, Args}}, _) ->
            Test ! {failure, Args}, ignore;
        (_, _) -> ignore
    end,
    ok = erpc:call(C, logger, add_primary_filter, [?MODULE, {Filter, undefined}]),
    Monitor = monitor(process, Pid),
    exit(Worker, kill),
    ?assertMatch({response, {error, {removal_interrupted, _}}}, erpc:wait_response(Cmd, 5000)),
    receive {'DOWN', Monitor, process, Pid, normal} -> ok after 10000 -> ct:fail(no_exit) end,
    receive
        {failure, [Id, C, B, Ref, Dir, {incomplete_delete, Dir, ["leftover.data"]}]} -> ok
    after 1000 -> ct:fail(no_cleanup_error)
    end,
    ?assertEqual({ok, <<"keep">>}, file:read_file(Leftover)),
    ?assertEqual(no, erpc:call(C, mnesia, system_info, [is_running])),
    ?assertEqual(1, erpc:call(C, meck, num_calls, [ekka_mnesia, delete_schema, []])).

t_finalizer_missing_receipt(Config) -> lost_receipt(removed, restore, Config).
t_finalizer_aborted(Config) -> lost_receipt(aborted, restore, Config).
t_permanent_receipt_loss(Config) -> lost_receipt(removed, permanent, Config).

lost_receipt(Result, Action, Config) ->
    [A, B, C] = proplists:get_value(nodes, Config),
    Tab = ekka_member_state,
    Test = self(),
    File = watch_deletion(B, C),
    case Result of
        aborted ->
            ok = erpc:call(B, meck, new, [ekka_mnesia, [passthrough, no_link]]),
            ok = erpc:call(B, meck, expect, [ekka_mnesia, del_schema_copy, fun(_) -> {error, injected} end]);
        removed -> ok
    end,
    ok = erpc:call(B, meck, new, [ekka_leave_finalizer, [passthrough, no_link]]),
    ok = erpc:call(B, meck, expect, [ekka_leave_finalizer, finish, fun(_, Receipt) ->
        Test ! {committed, self(), Receipt},
        receive never -> ok end
    end]),
    Cmd = erpc:send_request(B, ekka, force_leave, [C]),
    {Worker, Cookie, Ref} = receive
        {committed, W, {C, Id, R, Result}} -> {W, Id, R}
    after 10000 -> ct:fail(no_receipt)
    end,
    {ok, {Tab, C, State, Gen, {Ref, Result}, Extra} = Original} = erpc:call(B, Tab, lookup, [C]),
    ?assertEqual(unknown, erpc:call(B, Tab, attempt_result, [C, make_ref(), Cookie])),
    ?assertEqual(unknown, erpc:call(B, Tab, attempt_result, [C, Ref, other])),
    case Result of
        removed ->
            ok = erpc:call(B, mnesia, dirty_write, [{Tab, C, active, 1, undefined, Extra}]),
            await(fun() -> erpc:call(B, Tab, lookup, [C]) =:= {ok, {Tab, C, State, Gen, undefined, Extra}} end),
            ?assertEqual(removed, phase(B, C)),
            ?assertEqual(unknown, erpc:call(B, Tab, attempt_result, [C, Ref, Cookie]));
        aborted ->
            ok = erpc:call(B, mnesia, dirty_write, [{Tab, C, State, Gen, undefined, Extra}])
    end,
    [begin
        ok = erpc:call(N, meck, new, [Tab, [passthrough, no_link]]),
        ok = erpc:call(N, meck, expect, [Tab, attempt_result, fun(Name, Attempt, Cluster) ->
            Response = case application:get_env(ekka, simulated_reply) of
                {ok, Answer} -> Answer;
                undefined -> meck:passthrough([Name, Attempt, Cluster])
            end,
            Test ! {queried, node(), Name, Attempt, Cluster, Response},
            case Response of
                {throw, Value} -> meck:exception(throw, Value);
                _ -> Response
            end
        end])
    end || N <- [A, B]],
    Watch = fun
        (#{level := warning, msg := {"Removal unresolved, services stopped" ++ _, Args}}, _) ->
            Test ! {unresolved, erlang:monotonic_time(second), Args},
            ignore;
        (_, _) -> ignore
    end,
    ok = erpc:call(C, logger, add_primary_filter, [?MODULE, {Watch, undefined}]),
    exit(Worker, kill),
    ?assertMatch({response, {error, {removal_interrupted, _}}}, erpc:wait_response(Cmd, 5000)),
    Query = fun(N, Value) ->
        receive {queried, N, C, Ref, Cookie, Value} -> ok after 10000 -> ct:fail({missing_query, N, Value}) end
    end,
    Query(A, unknown),
    Query(B, unknown),
    First = receive {unresolved, T, [Cookie, C, B, Ref, [unknown, unknown], []]} -> T
            after 1000 -> error(no_warning) end,
    assert_preserved(C, File),
    ok = erpc:call(A, application, set_env, [ekka, simulated_reply, {throw, removed}]),
    Query(A, {throw, removed}),
    Query(B, unknown),
    assert_preserved(C, File),
    ok = erpc:call(A, application, set_env, [ekka, simulated_reply, removed]),
    ok = erpc:call(B, application, set_env, [ekka, simulated_reply, aborted]),
    Query(A, removed),
    Query(B, aborted),
    assert_preserved(C, File),
    receive {unresolved, _, _} -> error(repeated_warning) after 100 -> ok end,
    case Action of
        restore -> restore_receipt(A, B, C, Original, Result, Cookie, Ref, Query);
        permanent ->
            Query(A, removed),
            Query(B, aborted),
            receive {unresolved, Next, [Cookie, C, B, Ref, _, []]} -> ?assert(Next - First >= 60)
            after 65000 -> error(no_followup_warning)
            end,
            assert_preserved(C, File),
            ok = ekka_ct:stop_slave(C)
    end.

restore_receipt(A, B, C, Original, Result, Cookie, Ref, Query) ->
    ok = erpc:call(B, mnesia, dirty_write, [Original]),
    Other = case Result of
        removed ->
            ok = erpc:call(A, application, unset_env, [ekka, simulated_reply]),
            removed;
        aborted ->
            ok = erpc:call(A, application, set_env, [ekka, simulated_reply, unknown]),
            unknown
    end,
    ok = erpc:call(B, application, unset_env, [ekka, simulated_reply]),
    Query(A, Other),
    Query(B, Result),
    case Result of
        removed -> assert_finalized(B, C, Ref, Cookie);
        aborted ->
            await(fun() -> ekka:is_running(C, ekka) end),
            ?assertEqual(0, erpc:call(C, meck, num_calls, [ekka_mnesia, delete_schema, []])),
            ?assertEqual(Cookie, erpc:call(C, mnesia, table_info, [schema, cookie]))
    end.

t_snapshot_repair_fields(Config) ->
    [A, B] = proplists:get_value(nodes, Config),
    ok = stop_clean(B),
    Tab = ekka_member_state,
    N = 'historical@localhost',
    Id = erpc:call(A, mnesia, table_info, [schema, cookie]),
    Extra = #{unrelated => true},
    Write = fun(Row) -> erpc:call(A, mnesia, dirty_write, [Row]) end,
    Read = fun() -> erpc:call(A, Tab, lookup, [N]) end,
    Observe = fun(D) -> erpc:call(A, ekka_member_snapshot, observe, [Id, #{N => D}]) end,
    File = filename:join(erpc:call(A, ekka_mnesia, data_dir, []), "ekka_member_snapshot"),
    R1 = make_ref(),
    ok = Write({Tab, N, active, 1, {R1, aborted}, Extra}),
    maintain(A),
    {ok, <<"EKMS", 1, _:32, Payload/binary>> = First} = file:read_file(File),
    ?assertMatch(#{members := #{N := {active, 1}}}, binary_to_term(Payload)),
    ok = Write({Tab, N, active, 1, {make_ref(), aborted}, Extra#{changed => true}}),
    maintain(A),
    ?assertEqual({ok, First}, file:read_file(File)),
    ok = Write({Tab, N, active, 1, {R1, aborted}, Extra}),
    ok = Observe({removed, 2}),
    maintain(A),
    ?assertEqual({ok, {Tab, N, removed, 2, undefined, Extra}}, Read()),
    ?assertEqual(unknown, erpc:call(A, Tab, attempt_result, [N, R1, Id])),
    R2 = make_ref(),
    Row = {Tab, N, removed, 2, {R2, removed}, Extra},
    ok = Write(Row),
    maintain(A),
    ?assertEqual({ok, Row}, Read()),
    ok = Observe({active, 3}),
    maintain(A),
    ?assertEqual({ok, {Tab, N, active, 3, undefined, Extra}}, Read()),
    ok = erpc:call(A, mnesia, dirty_delete, [Tab, N]),
    maintain(A),
    ?assertEqual({ok, {Tab, N, active, 3, undefined, #{}}}, Read()),
    Conflict = {Tab, N, removed, 3, {R2, removed}, Extra},
    ok = Write(Conflict),
    maintain(A),
    ?assertEqual({ok, Conflict}, Read()),
    ?assertEqual(undefined, erpc:call(A, Tab, removed_generation, [N])),
    ?assertMatch({ok, #{members := #{N := {active, 3}}}}, erpc:call(A, ekka_member_snapshot, read, [])),
    ?assertMatch({error, {conflicting_decisions, N, _, _}}, erpc:call(A, ekka, force_leave, [N])),
    ok = Write({Tab, N, removed, 4, {R2, removed}, Extra}),
    {Tab, A} ! {mnesia_table_event, {write, Row, stale}},
    maintain(A),
    ?assertEqual(4, erpc:call(A, Tab, removed_generation, [N])),
    ?assertMatch({ok, #{members := #{N := {removed, 4}}}}, erpc:call(A, ekka_member_snapshot, read, [])).

t_stale_pending_repair(Config) ->
    [A, C] = proplists:get_value(nodes, Config),
    Tab = ekka_member_state,
    Id = erpc:call(A, mnesia, table_info, [schema, cookie]),
    ok = stop_clean(C),
    Test = self(),
    Owner = spawn_link(A, fun() ->
        lock(C, self(), [A], fun() ->
            Test ! {guarded, self()},
            receive release -> ok after 10000 -> error(guard_timeout) end
        end)
    end),
    receive {guarded, Owner} -> ok after 3000 -> ct:fail(no_guard) end,
    Ref = make_ref(),
    Extra = #{custom => value},
    Pending = {Tab, C, active, 1, {Ref, pending}, Extra},
    ok = erpc:call(A, meck, new, [Tab, [passthrough, no_link]]),
    try
        ok = erpc:call(A, mnesia, dirty_write, [Pending]),
        maintain(A),
        ?assertEqual({ok, Pending}, erpc:call(A, Tab, lookup, [C])),
        ok = erpc:call(A, ekka_member_snapshot, observe, [Id, #{C => {removed, 2}}]),
        maintain(A),
        ?assertEqual({ok, Pending}, erpc:call(A, Tab, lookup, [C])),
        ?assertEqual(true, erpc:call(A, Tab, member, [C]))
    after Owner ! release end,
    await(fun() -> not erpc:call(A, erlang, is_process_alive, [Owner]) end),
    Fixed = {Tab, C, removed, 2, undefined, Extra},
    [begin
        ok = erpc:call(A, mnesia, dirty_write, [Pending]),
        maintain(A),
        ?assertEqual({ok, Fixed}, erpc:call(A, Tab, lookup, [C])),
        ?assertEqual(unknown, erpc:call(A, Tab, attempt_result, [C, Ref, Id])),
        ?assertEqual(0, erpc:call(A, meck, num_calls, [Tab, finish, [C, Ref, '_']])),
        assert_absent(A, C)
    end || _ <- [with_schema, without_schema]].

t_old_table_load(Config) ->
    [A, B, C] = proplists:get_value(nodes, Config),
    Tab = ekka_member_state,
    [maintain(N) || N <- [A, B]],
    [ok = erpc:call(N, mnesia, set_master_nodes, [Tab, [A]]) || N <- [A, B]],
    ok = stop_clean(A),
    ok = stop_clean(C),
    ok = erpc:call(B, ekka, force_leave, [C]),
    ok = stop_clean(B),
    A = restart_vm(A),
    ok = erpc:call(A, mnesia, start, []),
    ok = erpc:call(A, mnesia, wait_for_tables, [[Tab], 10000]),
    ?assertMatch({ok, {Tab, C, active, 1, _, _}}, erpc:call(A, Tab, lookup, [C])),
    B = restart_vm(B),
    ok = erpc:call(B, mnesia, start, []),
    ok = erpc:call(B, mnesia, wait_for_tables, [[Tab], 10000]),
    ct:pal("Before recovery: ~p", [[replica_info(N) || N <- [A, B]]]),
    ?assertEqual(A, erpc:call(B, mnesia, table_info, [Tab, load_node])),
    ?assertMatch({ok, {Tab, C, active, 1, _, _}}, erpc:call(B, Tab, lookup, [C])),
    ?assertMatch({ok, #{members := #{C := {removed, 2}}}}, erpc:call(B, ekka_member_snapshot, read, [])),
    ok = erpc:call(B, ekka, start, [], 20000),
    ok = erpc:call(A, ekka, start, [], 20000),
    assert_restored_schema_preserves_removal(A, B, C),
    [?assertEqual({ok, {Tab, C, removed, 2, undefined, #{}}}, erpc:call(N, Tab, lookup, [C]))
     || N <- [A, B]].

t_fresh_discovery(Config) ->
    [A,C] = proplists:get_value(nodes, Config),
    await_enabled(C),
    Id = cookie(A),
    ?assertNotEqual(Id, cookie(C)),
    ok = erpc:call(C, ekka_cluster, join, [A, auto]),
    ?assertEqual(Id, cookie(C)),
    ?assertMatch({ok, #{cluster_id := Id, local_generation := 1, joining := false}},
                 erpc:call(C, ekka_member_snapshot, read, [])),
    ?assertEqual(ready, erpc:call(A, ekka_member_state, cleanup, [C])).

cookie(N) -> erpc:call(N, mnesia, table_info, [schema, cookie]).

replacement(Config) ->
    [B, C] = proplists:get_value(nodes, Config),
    ok = erpc:call(B, ekka, force_leave, [C], 15000),
    await_enabled(C),
    ?assertNotEqual(cookie(B), cookie(C)),
    {B, C}.

t_replacement(Config) ->
    {B, C} = replacement(Config),
    {ok, {_, C, removed, 2, {Ref, removed}, _}} = erpc:call(B, ekka_member_state, lookup, [C]),
    Standalone = cookie(C),
    Id = cookie(B),
    await_inventory(B, Id, #{B => {active, 1}, C => {removed, 2}}, []),
    ?assertNot(erpc:call(B, ekka_mnesia, initial_schema, [])),
    ?assertEqual({error, {explicit_join_required, C}}, erpc:call(C, ekka_cluster, join, [B, auto])),
    ?assertEqual(Standalone, cookie(C)),
    ?assert(ekka:is_running(C, ekka)),
    ok = erpc:call(C, ekka, join, [B]),
    ?assertEqual(Id, cookie(C)),
    ?assertEqual(unknown, erpc:call(B, ekka_member_state, attempt_result, [C, Ref, Id])),
    ?assertMatch({ok, #{local_generation := 3, cluster_id := Id, joining := false}},
                 erpc:call(C, ekka_member_snapshot, read, [])),
    ?assertEqual({required, 3}, erpc:call(C, ekka_member_state, cleanup, [C])),
    Members = #{B => {active, 1}, C => {active, 3}},
    await_inventory(B, Id, Members, [C]),
    ok = erpc:call(C, ekka_member_state, confirm_cleanup, [3]),
    await_inventory(B, Id, Members, []),
    ?assertEqual(ready, erpc:call(B, ekka_member_state, cleanup, [C])),
    ?assertEqual({error, {already_in_cluster, B}}, erpc:call(C, ekka, join, [B])),
    {B, C} = replacement(Config),
    ok = erpc:call(C, ekka, join, [B]),
    ?assertEqual({error, member_generation_changed}, erpc:call(C, ekka_member_state, confirm_cleanup, [3])),
    ?assertEqual({required, 5}, erpc:call(B, ekka_member_state, cleanup, [C])),
    ok = erpc:call(C, ekka_member_state, confirm_cleanup, [5]),
    ?assertMatch({ok, {ekka_member_state, C, active, 5, undefined, #{cleaned_generation := 5}}},
                 erpc:call(B, ekka_member_state, lookup, [C])).

t_join_reject_history(Config) ->
    {B, C} = replacement(Config),
    Id = cookie(B),
    ?assertEqual({error, unclean_join_source}, erpc:call(B, ekka, join, [C])),
    ?assertEqual(Id, cookie(B)),
    ?assert(ekka:is_running(B, ekka)),
    ?assertEqual(removed, phase(B, C)).

refuse_cleanup(preflight, _) -> ok;
refuse_cleanup(before_delete, _) -> {error, cleanup_refused};
refuse_cleanup(after_delete, Dir) -> file:delete(application_marker(Dir)).

t_join_cleanup_refused(Config) ->
    {B, C} = replacement(Config),
    Id = cookie(C),
    await_inventory(C, Id, #{C => {active, 1}}, []),
    Before = erpc:call(C, ekka_member_snapshot, read, []),
    Marker = application_file(C),
    Schema = filename:join(erpc:call(C, ekka_mnesia, data_dir, []), "schema.DAT"),
    ok = erpc:call(C, ekka, callback, [schema_cleanup, fun ?MODULE:refuse_cleanup/2]),
    ?assertEqual({error, cleanup_refused}, erpc:call(C, ekka, join, [B])),
    ?assertEqual(no, erpc:call(C, mnesia, system_info, [is_running])),
    ?assert(filelib:is_regular(Schema)),
    ?assertEqual({ok, <<"retained">>}, file:read_file(Marker)),
    ?assertEqual(Before, erpc:call(C, ekka_member_snapshot, inspect, [])),
    ok = ekka_ct:stop_slave(C),
    C = restart_vm(C),
    ok = erpc:call(C, ekka, start, []),
    ?assertEqual(Id, cookie(C)),
    ?assertEqual(removed, phase(B, C)).

t_join_marker_failed(Config) ->
    {B, C} = replacement(Config),
    Dir = erpc:call(C, ekka_mnesia, data_dir, []),
    Temp = filename:join(Dir, "ekka_member_snapshot.tmp"),
    Id = cookie(C),
    ok = file:make_dir(Temp),
    ?assertMatch({error, {open_snapshot, Temp, _}}, erpc:call(C, ekka, join, [B])),
    ?assertEqual(no, erpc:call(C, mnesia, system_info, [is_running])),
    ?assert(filelib:is_file(filename:join(Dir, "schema.DAT"))),
    ?assertMatch({ok, #{joining := false, cluster_id := Id}}, erpc:call(C, ekka_member_snapshot, read, [])),
    ok = file:del_dir(Temp),
    ok = erpc:call(C, ekka, start, []),
    ?assertEqual(Id, cookie(C)),
    ?assertEqual(removed, phase(B,C)).

t_join_before_delete(Config) -> interrupted_join(before_delete, Config).
t_join_after_delete(Config) -> interrupted_join(after_delete, Config).
t_join_ram_copy(Config) -> interrupted_join(ram_copy, Config).
t_join_disc_copy(Config) -> interrupted_join(disc_copy, Config).

interrupted_join(Stage, Config) ->
    {B, C} = replacement(Config),
    Test = self(),
    Pause = fun() ->
        Test ! {interrupted, self()},
        receive resume -> ok after 30000 -> error(not_interrupted) end
    end,
    case Stage of
        before_delete ->
            join_hook(C, ekka_member_snapshot, begin_join,
                      fun(S, Id) -> ok = meck:passthrough([S, Id]), Pause() end);
        after_delete ->
            join_hook(C, ekka_member_snapshot, after_delete,
                      fun(Cleanup) -> ok = meck:passthrough([Cleanup]), Pause() end);
        ram_copy ->
            join_hook(C, mnesia, change_table_copy_type,
                      fun(schema, _, disc_copies) -> Pause();
                         (T, N, Type) -> meck:passthrough([T, N, Type]) end);
        disc_copy ->
            join_hook(B, ekka_member_state, commit_join,
                      fun(Pid, Monitor, Id, Prev) ->
                          Test ! {copy_ready, Pid, Monitor, Id, Prev},
                          Pause()
                      end)
    end,
    Join = erpc:send_request(C, ekka, join, [B]),
    Paused = receive {interrupted, P} -> P after 10000 -> error({not_reached, Stage, erpc:wait_response(Join, 0)}) end,
    Id = cookie(B),
    Schema = filename:join(erpc:call(C, ekka_mnesia, data_dir, []), "schema.DAT"),
    ?assertMatch({ok, #{joining := true, cluster_id := Id, local_generation := undefined}},
                 erpc:call(C, ekka_member_snapshot, read, [])),
    ?assertNot(ekka:is_running(C, ekka)),
    ?assertEqual({error, {route_cleanup_busy, C}}, erpc:call(B, ekka_removal_worker, reconcile, [C])),
    ?assertMatch({ok, {_, C, removed, 2, {_, removed}, _}}, erpc:call(B, ekka_member_state, lookup, [C])),
    case Stage of
        before_delete -> ?assert(filelib:is_file(Schema));
        after_delete -> ?assertNot(filelib:is_file(Schema));
        ram_copy -> ?assert(lists:member(C, erpc:call(B, mnesia, table_info, [schema, ram_copies])));
        disc_copy ->
            ?assert(lists:member(C, erpc:call(B, mnesia, table_info, [ekka_member_state, active_replicas]))),
            receive
                {copy_ready, Owner, Monitor, Id, {removed, 2}} ->
                    ?assert(erpc:call(C, ekka_mnesia, copy_complete, [Owner, Monitor, Id])),
                    exit(Owner, kill)
            after 1000 -> error(no_copy)
            end
    end,
    exit(Paused, kill),
    ?assertExit({signal, killed}, erpc:receive_response(Join, 5000)),
    ?assertMatch({error, {incomplete_join, _}}, erpc:call(C, ekka_member_snapshot, inspect, [])),
    ok = ekka_ct:stop_slave(C),
    C = restart_vm(C),
    ?assertMatch({incomplete_join, _}, ekka_member_admission_SUITE:reject_start(C, no)),
    ?assertEqual(removed, phase(B,C)).

join_hook(Node, Mod, Fun, Hook) ->
    ok = erpc:call(Node, meck, new, [Mod, [no_link, passthrough]]),
    ok = erpc:call(Node, meck, expect, [Mod, Fun, Hook]).

t_join_target_snapshot_failed(Config) ->
    {B, C} = replacement(Config),
    join_hook(B, ekka_member_snapshot, observe, fun(_, _) -> {error, enospc} end),
    ?assertEqual({error, {join_committed_snapshot_failed, 3, enospc}}, erpc:call(C, ekka, join, [B])),
    ?assertMatch({ok, {_, C, active, 3, undefined, _}}, erpc:call(B, ekka_member_state, lookup, [C])),
    ?assertMatch(#{target := C, table := #{decision := {active, 3}},
                   snapshot := #{decision := {removed, 2}}},
                 erpc:call(B, ekka_member_state, diagnostics, [C])),
    ?assertMatch({error, {incomplete_join, _}}, erpc:call(C, ekka_member_snapshot, inspect, [])),
    ?assertNot(ekka:is_running(C, ekka)).

t_join_local_snapshot_failed(Config) ->
    {B, C} = replacement(Config),
    Dir = erpc:call(C, ekka_mnesia, data_dir, []),
    join_hook(C, ekka_member_snapshot, complete_join, fun(_, _) -> {error, enospc} end),
    ?assertEqual({error, {join_committed_identity_failed, 3, enospc}}, erpc:call(C, ekka, join, [B])),
    ?assertMatch({ok, #{members := #{C := {active, 3}}}}, erpc:call(B, ekka_member_snapshot, read, [])),
    ?assertMatch(#{snapshot := #{joining := true, local_generation := undefined}},
                 erpc:call(C, ekka_member_state, diagnostics, [C])),
    ?assertMatch({error, {incomplete_join, _}}, erpc:call(C, ekka_member_snapshot, inspect, [])),
    ?assertNot(ekka:is_running(C, ekka)),
    stopped = erpc:call(C, mnesia, stop, []),
    ok = ekka_ct:stop_slave(C),
    await(fun() -> not lists:member(C, erpc:call(B, ekka_mnesia, running_nodes, [])) end),
    ok = erpc:call(B, ekka, force_leave, [C]),
    ?assertMatch({ok, {_, C, removed, 4, _, _}}, erpc:call(B, ekka_member_state, lookup, [C])),
    ok = file:rename(Dir, Dir ++ ".incomplete"),
    C = restart_vm(C),
    ok = erpc:call(C, ekka, start, []),
    ok = erpc:call(C, ekka, join, [B]),
    ?assertMatch({ok, #{joining := false, local_generation := 5}}, erpc:call(C, ekka_member_snapshot, read, [])),
    ?assertEqual({required, 5}, erpc:call(B, ekka_member_state, cleanup, [C])).

t_join_reply_lost(Config) ->
    {B, C} = replacement(Config),
    ok = erpc:call(C, ekka, callback, [reboot, fun() -> exit(self(), kill) end]),
    ?assertExit({signal, killed}, erpc:call(C, ekka, join, [B])),
    ?assertMatch({ok, #{joining := false, local_generation := 3}}, erpc:call(C, ekka_member_snapshot, read, [])),
    [begin
         ?assertMatch(#{snapshot := #{joining := false, decision := {active, 3}},
                        table := #{decision := {active, 3}, cleaned_generation := unknown}},
                      erpc:call(N, ekka_member_state, diagnostics, [C]))
     end || N <- [B,C]],
    stopped = erpc:call(C, mnesia, stop, []),
    ok = ekka_ct:stop_slave(C),
    C = restart_vm(C),
    ok = erpc:call(C, ekka, start, []),
    ?assertEqual(cookie(B), cookie(C)),
    ?assertEqual({required, 3}, erpc:call(C, ekka_member_state, cleanup, [C])).

t_join_stale_ack(Config) ->
    {B, C} = replacement(Config),
    Test = self(),
    join_hook(B, ekka_member_state, commit_join, fun(Pid, Monitor, Id, Prev) ->
        {ok, 3} = meck:passthrough([Pid, Monitor, Id, Prev]),
        Test ! {committed, self()},
        receive reply -> {ok, 3} after 15000 -> error(no_reply) end
    end),
    Join = erpc:send_request(C, ekka, join, [B]),
    Worker = receive {committed, P} -> P after 10000 -> error(no_commit) end,
    stopped = erpc:call(C, mnesia, stop, []),
    ok = erpc:call(C, mnesia, start, []),
    Worker ! reply,
    ?assertEqual({response, {error, {join_committed_identity_failed, 3, join_copy_changed}}},
                 erpc:wait_response(Join, 5000)),
    ?assertMatch({error, {incomplete_join, _}}, erpc:call(C, ekka_member_snapshot, inspect, [])).
