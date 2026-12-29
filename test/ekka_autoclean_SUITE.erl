%%--------------------------------------------------------------------
%% Copyright (c) 2019 EMQ Technologies Co., Ltd. All Rights Reserved.
%%
%% Licensed under the Apache License, Version 2.0 (the "License");
%% you may not use this file except in compliance with the License.
%% You may obtain a copy of the License at
%%
%%     http://www.apache.org/licenses/LICENSE-2.0
%%
%% Unless required by applicable law or agreed to in writing, software
%% distributed under the License is distributed on an "AS IS" BASIS,
%% WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
%% See the License for the specific language governing permissions and
%% limitations under the License.
%%--------------------------------------------------------------------

-module(ekka_autoclean_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include("ekka.hrl").
-include_lib("eunit/include/eunit.hrl").

all() -> ekka_ct:all(?MODULE).

init_per_suite(Config) ->
    ok = application:set_env(ekka, cluster_name, ekka),
    Previous = application:get_env(ekka, cluster_autoclean),
    ok = application:set_env(ekka, cluster_autoclean, 1000),
    ok = application:set_env(ekka, cluster_discovery, {manual, []}),
    try
        ok = ekka:start(),
        [{autoclean, Previous} | Config]
    catch
        Class:Reason:Stack ->
            restore_autoclean(Previous),
            erlang:raise(Class, Reason, Stack)
    end.

end_per_suite(Config) ->
    try
        application:stop(ekka),
        ekka_mnesia:ensure_stopped()
    after
        restore_autoclean(proplists:get_value(autoclean, Config))
    end.

restore_autoclean({ok, Previous}) -> application:set_env(ekka, cluster_autoclean, Previous);
restore_autoclean(undefined) -> application:unset_env(ekka, cluster_autoclean).

t_extend_autoclean(_) ->
    From = timer:minutes(5),
    To = timer:hours(24),
    Timer = make_ref(),
    Old = {autoclean, From, Timer},
    New = {autoclean, To, Timer},
    Previous = ekka:env(cluster_autoclean),
    try
        ok = application:unset_env(ekka, cluster_autoclean),
        ?assertEqual(Old, ekka_autoclean:extend(From, To, Old)),
        ?assertEqual(undefined, ekka:env(cluster_autoclean)),
        ok = application:set_env(ekka, cluster_autoclean, From + 1),
        ?assertEqual(Old, ekka_autoclean:extend(From, To, Old)),
        ?assertEqual({ok, From + 1}, ekka:env(cluster_autoclean)),
        ok = application:set_env(ekka, cluster_autoclean, From),
        ?assertEqual(undefined, ekka_autoclean:extend(From, To, undefined)),
        ?assertEqual({ok, From}, ekka:env(cluster_autoclean)),
        ?assertEqual(New, ekka_autoclean:extend(From, To, Old)),
        ?assertEqual({ok, To}, ekka:env(cluster_autoclean)),
        ?assertEqual(New, ekka_autoclean:extend(From, To, New))
    after
        restore_autoclean(Previous)
    end.

t_autoclean(_) ->
    with_peer(autoclean_expiry, fun(Peer) ->
        {ok, Expiry} = ekka:env(cluster_autoclean),
        Ref = pause_autoclean(Peer),
        BeforeStop = erlang:timestamp(),
        ok = ekka_ct:stop_slave(Peer),
        {Cleaner, Attempt, LTime} = next_attempt(Ref),
        Cleaner ! {Ref, continue},
        %% The deadline is anchored to the local observation of the peer going down, not to
        %% the moment the test stopped it.
        ?assert(timer:now_diff(LTime, BeforeStop) > 0),
        Elapsed = timer:now_diff(Attempt, LTime) div 1000,
        ?assert(Elapsed > Expiry),
        ?assert(Elapsed =< Expiry + Expiry div 4 + 1000),
        wait_removed(Peer)
    end).

t_busy_retries(_) ->
    with_peer(autoclean_busy, fun(Peer) ->
        Ref = pause_autoclean(Peer),
        ok = ekka_ct:stop_slave(Peer),
        {First, _, _} = next_attempt(Ref),
        First ! {Ref, busy},
        {Retry, _, _} = next_attempt(Ref),
        try
            ?assert(lists:member(Peer, ekka_mnesia:cluster_nodes(all)))
        after
            Retry ! {Ref, continue}
        end,
        wait_removed(Peer)
    end).

t_committed_snapshot_failure(_) ->
    committed_warning(snapshot, "Removal committed", "snapshot").

t_unconfirmed_decision(_) ->
    committed_warning(decision, "Schema copy removed", "unconfirmed").

committed_warning(Fault, Prefix, Detail) ->
    B = isolated_member(clean_coordinator),
    C = isolated_member(clean_target),
    Test = self(),
    try
        ok = erpc:call(C, ekka, join, [B]),
        case Fault of
            snapshot ->
                Dir = erpc:call(B, ekka_mnesia, data_dir, []),
                ok = file:make_dir(filename:join(Dir, "ekka_member_snapshot.tmp"));
            decision ->
                ekka_member_state_SUITE:join_hook(B, ekka_member_state, finish,
                    fun(_, _, _) -> {error, injected} end)
        end,
        Filter = fun
            (#{msg := {"Ekka(Autoclean): " ++ Fmt, Args}}, _) ->
                Test ! {warning, lists:flatten(io_lib:format(Fmt, Args))}, ignore;
            (_, _) -> ignore
        end,
        ok = erpc:call(B, logger, add_primary_filter, [?MODULE, {Filter, undefined}]),
        ok = ekka_member_state_SUITE:stop_clean(C),
        receive
            {warning, Text} ->
                ?assertEqual(false, erpc:call(B, ekka_member_state, member, [C])),
                Expected = case Fault of snapshot -> removed; decision -> pending end,
                ?assertEqual(Expected, ekka_member_state_SUITE:phase(B, C)),
                ?assert(lists:prefix(Prefix, Text)),
                ?assert(string:find(Text, atom_to_list(C)) =/= nomatch),
                ?assert(string:find(Text, Detail) =/= nomatch),
                ?assertEqual(nomatch, string:find(Text, "kept"))
        after 12000 -> error(no_autoclean_warning)
        end
    after
        ekka_ct:stop_slave(C),
        ekka_ct:stop_slave(B)
    end.

t_mutual_removal(_) ->
    A = isolated_member(clean_a),
    B = isolated_member(clean_b),
    Test = self(),
    try
        ok = erpc:call(B, ekka, join, [A]),
        [begin
             true = monitor_node(N, true),
             ok = erpc:call(N, ekka, callback, [invalidated, fun() ->
                 Test ! {expired, node(), self()},
                 receive stop -> ok after 10000 -> ok end
             end]),
             ok = erpc:call(N, ekka, callback, [mutual_removal, fun(Details) ->
                 Test ! {mutual, node(), Details}
             end])
         end || N <- [A,B]],
        Cookie = erpc:call(B, erlang, get_cookie, []),
        true = erpc:call(B, erlang, set_cookie, [A, autoclean_disconnected]),
        true = erpc:call(B, erlang, disconnect_node, [A]),
        Id = ekka_member_state_SUITE:cookie(A),
        [begin
             ekka_member_state_SUITE:await(fun() ->
                 erpc:call(N, ekka_member_state, phase, [Peer]) =:= removed
             end),
             ?assertEqual([N], erpc:call(N, mnesia, system_info, [db_nodes])),
             ?assertEqual({Id, 1, {removed, 2}}, erpc:call(N, ekka_member_admission, identity, [Peer])),
             ?assertEqual(ok, erpc:call(N, ekka_member_admission, status, []))
         end || {N, Peer} <- [{A,B}, {B,A}]],
        true = erpc:call(B, erlang, set_cookie, [A, Cookie]),
        pong = erpc:call(B, net_adm, ping, [A]),
        %% One event must communicate both decisions without reporting a new partition.
        Monitor = erpc:call(A, erlang, whereis, [ekka_node_monitor]),
        ekka_node_monitor_SUITE:inconsistent(Monitor, B),
        [begin
             receive {mutual, N, #{peer := Peer, local_removal := 2, peer_removal := 2}} -> ok
             after 6000 -> error({missing_mutual_removal, N}) end,
             ?assertEqual([], erpc:call(N, ekka_node_monitor, partitions, [])),
             ?assertEqual(ok, erpc:call(N, ekka_member_admission, status, [])),
             ?assertEqual(ok, erpc:call(N, ekka_member_state, sync, [periodic])),
             ?assertEqual({Id, 1, {active, 1}}, erpc:call(N, ekka_member_admission, current, [N])),
             ?assertEqual([N], erpc:call(N, mnesia, system_info, [running_db_nodes]))
         end || {N, Peer} <- [{A,B}, {B,A}]],
        receive {expired, N, _} -> error({unexpected_expiry, N})
        after 2000 -> ok end
    after
        ekka_ct:stop_slave(B),
        ekka_ct:stop_slave(A)
    end.

isolated_member(Name) ->
    N = ekka_ct:start_slave(node, Name),
    ekka_member_admission_SUITE:callbacks(N),
    ok = erpc:call(N, application, set_env, [ekka, cluster_autoclean, 1500, [{persistent, true}]]),
    ok = erpc:call(N, ekka, start, []),
    ekka_member_state_SUITE:await_enabled(N),
    N.

t_schema_delete_failure_retries(_) ->
    with_peer(autoclean_schema_abort, fun(Peer) ->
        Test = self(),
        Monitor = fun({membership, Event}) -> Test ! Event end,
        ok = ekka:monitor(membership, Monitor),
        Ref = pause_autoclean(Peer),
        Cleaner = whereis(ekka_node_monitor),
        try
            ok = meck:new(mnesia, [passthrough, unstick]),
            ok = meck:expect(mnesia, del_table_copy, fun
                (schema, Node) when Node =:= Peer -> {aborted, schema_delete_failed};
                (Table, Node) -> meck:passthrough([Table, Node])
            end),
            ok = ekka_ct:stop_slave(Peer),
            {Cleaner, _, _} = next_attempt(Ref),
            Cleaner ! {Ref, continue},
            receive {Ref, result, Result} -> ?assertEqual({error, schema_delete_failed}, Result)
            after 5000 -> error(no_removal_result)
            end,
            {Cleaner, _, _} = next_attempt(Ref),
            ?assertEqual(Cleaner, whereis(ekka_node_monitor)),
            ?assertMatch(#member{status = down}, ekka_membership:lookup_member(Peer)),
            ?assert(lists:member(Peer, ekka_mnesia:cluster_nodes(all))),
            receive {node, leaving, Peer} -> error(unexpected_leaving) after 100 -> ok end,
            ok = meck:unload(mnesia),
            Cleaner ! {Ref, continue},
            receive {node, leaving, Peer} -> ok after 5000 -> error(no_leaving) end,
            wait_removed(Peer)
        after
            Cleaner ! {Ref, continue},
            catch meck:unload(mnesia),
            ekka:unmonitor(membership, Monitor)
        end
    end).

t_return_during_autoclean(_) ->
    with_peer(autoclean_return, fun(Peer) ->
        Ref = pause_autoclean(Peer),
        ok = ekka_ct:stop_slave(Peer),
        {Cleaner, _, _} = next_attempt(Ref),
        try
            Peer = ekka_ct:start_slave(ekka, autoclean_return),
            ok = ekka_ct:wait_running(Peer),
            ?assert(lists:member(Peer, ekka_mnesia:running_nodes()))
        after
            Cleaner ! {Ref, continue}
        end,
        receive {Ref, result, Result} -> ?assertEqual(ignore, Result)
        after 10000 -> error(autoclean_not_resumed)
        end,
        ?assert(lists:member(Peer, ekka_mnesia:cluster_nodes(all))),
        ?assert(lists:member(node(), rpc:call(Peer, ekka_mnesia, running_nodes, []))),
        ?assert(ekka:is_running(Peer, ekka))
    end).

pause_autoclean(Peer) ->
    Test = self(),
    Ref = make_ref(),
    ok = ekka:callback(membership_guard, fun
        (Node, [], Action) when Node =:= Peer ->
            #member{ltime = LTime} = ekka_membership:lookup_member(Node),
            Test ! {Ref, attempt, self(), erlang:timestamp(), LTime},
            receive
                {Ref, busy} -> {error, busy};
                {Ref, continue} ->
                    Result = Action(),
                    Test ! {Ref, result, Result},
                    Result
            after 30000 -> {error, timeout}
            end;
        (_, _, Action) -> Action()
    end),
    Ref.

next_attempt(Ref) ->
    receive {Ref, attempt, Pid, Time, LTime} -> {Pid, Time, LTime}
    after 10000 -> error(autoclean_not_attempted)
    end.

with_peer(Name, Test) ->
    Peer = ekka_ct:start_slave(ekka, Name),
    try
        ok = rpc:call(Peer, ekka_cluster, join, [node()]),
        ?assert(lists:member(Peer, ekka_mnesia:running_nodes())),
        Test(Peer)
    after
        application:unset_env(ekka, {callback, membership_guard}),
        try
            case lists:member(Peer, ekka_mnesia:running_nodes()) of
                true -> rpc:call(Peer, ekka_cluster, leave, []);
                false -> ok
            end
        after
            ekka_ct:stop_slave(Peer)
        end
    end.

wait_removed(Peer) -> wait_removed(Peer, 100).

wait_removed(Peer, 0) ->
    ?assertNot(lists:member(Peer, ekka_mnesia:cluster_nodes(all)));
wait_removed(Peer, Tries) ->
    case lists:member(Peer, ekka_mnesia:cluster_nodes(all)) of
        false -> ok;
        true -> timer:sleep(50), wait_removed(Peer, Tries - 1)
    end.
