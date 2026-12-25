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

-module(ekka_node_monitor_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").

-define(MOCK_STATE, {?MODULE, mock_state}).

all() -> ekka_ct:all(?MODULE).

init_per_suite(Config) ->
    ok = application:set_env(ekka, cluster_discovery, {manual, []}),
    Autoheal = application:get_env(ekka, cluster_autoheal),
    ok = application:set_env(ekka, cluster_autoheal, false),
    application:ensure_all_started(ekka),
    %% Earlier suites can leave three-second confirmation timers addressed to the
    %% registered name. Let them expire with an empty partition list before testing.
    ok = clear_partitions(),
    timer:sleep(3100),
    [] = ekka_node_monitor:partitions(),
    [{cluster_autoheal, Autoheal} | Config].

end_per_suite(Config) ->
    case proplists:get_value(cluster_autoheal, Config) of
        undefined -> application:unset_env(ekka, cluster_autoheal);
        {ok, Autoheal} -> application:set_env(ekka, cluster_autoheal, Autoheal)
    end,
    ok = application:stop(ekka),
    ekka_mnesia:ensure_stopped().

init_per_testcase(_TestCase, Config) ->
    %% Clear partitions before a case arms anything. Autoheal stays off for the
    %% clear so the mnesia_up handler does not schedule another confirmation.
    ok = application:set_env(ekka, cluster_autoheal, false),
    ok = clear_partitions(),
    persistent_term:put(?MOCK_STATE, #{leader => node()}),
    ok = install_mocks(),
    ok = application:set_env(ekka, cluster_autoheal, true),
    Config.

end_per_testcase(_TestCase, _Config) ->
    ok = application:set_env(ekka, cluster_autoheal, false),
    ok = clear_partitions(),
    ok = meck:unload([ekka_membership, ekka_autoheal]),
    _ = persistent_term:erase(?MOCK_STATE),
    ok.

t_cast_heartbeat(_) ->
    ok = ekka_node_monitor:cast(node(), heartbeat).

t_cast_suspect(_) ->
    ok = ekka_node_monitor:cast(node(), {suspect, 'n1@127.0.0.1', 'n2@127.0.0.1'}).

t_cast_confirm(_) ->
    ok = ekka_node_monitor:cast(node(), {confirm, 'n1@127.0.0.1', down}).

t_cast_report_partition(_) ->
    ok = ekka_node_monitor:cast(node, {report_partition, 'n1@127.0.0.1'}).

t_cast_heal_partition(_) ->
    ok = ekka_node_monitor:cast(node, {heal_partition, ['n1@127.0.0.1']}).

t_handle_nodeup_info(_) ->
    ekka_node_monitor ! {nodeup, 'n1@127.0.0.1', []}.

t_handle_nodedown_info(_) ->
    ekka_node_monitor ! {nodedown, 'n1@127.0.0.1', []}.

t_run_after(_) ->
    TRef = ekka_node_monitor:run_after(100, heartbeat),
    ?assert(is_reference(TRef)).

t_partitions(_) ->
    [] = ekka_node_monitor:partitions().

t_check_after_mnesia_up(_) ->
    with_validation_peers(fun(A, B, Monitor, Id) ->
        inconsistent(Monitor, B),
        Check = next_check(B),
        Monitor ! {mnesia_system_event, {mnesia_up, B}},
        ?assertEqual([], partitions(A)),
        %% An undef inside the new entry point is a transient failure.
        Check ! nested_undef,
        Retry = next_check(B),
        ?assertEqual([], partitions(A)),
        ?assertEqual(ok, erpc:call(A, ekka_member_admission, status, [])),
        Retry ! {reply, {Id, 1, {active, 1}}},
        ekka_member_state_SUITE:await(fun() -> partitions(A) =:= [B] end)
    end).

t_ignore_previous_connection(_) ->
    with_validation_peers(fun(A, B, Monitor, Id) ->
        inconsistent(Monitor, B),
        _First = next_check(B),
        Ref = validation_ref(Monitor, B),
        ?assert(is_reference(Ref)),
        Cookie = erpc:call(B, erlang, get_cookie, []),
        true = erpc:call(B, erlang, set_cookie, [A, monitor_disconnected]),
        true = erpc:call(B, erlang, disconnect_node, [A]),
        ekka_member_state_SUITE:await(fun() -> validation_ref(Monitor, B) =:= undefined end),
        true = erpc:call(B, erlang, set_cookie, [A, Cookie]),
        pong = erpc:call(B, net_adm, ping, [A]),
        inconsistent(Monitor, B),
        New = next_check(B),
        NewRef = validation_ref(Monitor, B),
        ?assert(is_reference(NewRef)),
        ?assertNotEqual(Ref, NewRef),
        Monitor ! {partition_identity, B, Ref, {Id, 1, {active, 1}}},
        Monitor ! {partition_identity, B, Ref, {Id, 1, {removed, 2}}},
        ?assertEqual([], partitions(A)),
        ?assertEqual(ok, erpc:call(A, ekka_member_admission, status, [])),
        Reply = {reply, {Id, 1, {active, 1}}},
        New ! Reply,
        %% Reconnecting Mnesia may also report the partition on this connection.
        ekka_member_state_SUITE:await(fun() ->
            receive {checking, B, Pid} -> Pid ! Reply after 0 -> ok end,
            partitions(A) =:= [B]
        end)
    end).

with_validation_peers(Test) ->
    A = ekka_member_admission_SUITE:start(validation_a),
    B = ekka_member_admission_SUITE:start(validation_b),
    Parent = self(),
    try
        ok = erpc:call(B, ekka, join, [A]),
        ok = erpc:call(A, application, set_env, [ekka, cluster_autoheal, false]),
        {Id, 1, {active, 1}} = erpc:call(B, ekka_member_admission, identity, [A]),
        ekka_member_state_SUITE:join_hook(B, ekka_member_admission, identity, fun(Peer) ->
            case self() =:= whereis(ekka_node_monitor) of
                true -> meck:passthrough([Peer]);
                false ->
                    Parent ! {checking, node(), self()},
                    receive
                        nested_undef -> ?MODULE:missing_identity(Peer);
                        {reply, Reply} -> Reply
                    after 5000 -> unknown
                    end
            end
        end),
        Test(A, B, erpc:call(A, erlang, whereis, [ekka_node_monitor]), Id)
    after
        ekka_ct:stop_slave(B),
        ekka_ct:stop_slave(A)
    end.

inconsistent(Monitor, Peer) ->
    Monitor ! {mnesia_system_event, {inconsistent_database, running_partitioned_network, Peer}}.

next_check(B) ->
    receive {checking, B, Pid} -> Pid after 8000 -> error(no_check) end.

partitions(N) -> erpc:call(N, ekka_node_monitor, partitions, []).

validation_ref(Monitor, B) ->
    {dictionary, Dict} = erpc:call(node(Monitor), erlang, process_info, [Monitor, dictionary]),
    proplists:get_value({ekka_node_monitor, validating, B}, Dict).

t_handle_unexpected(_) ->
    {reply, ignore, state} = ekka_node_monitor:handle_call(req, from, state),
    {noreply, state} = ekka_node_monitor:handle_cast(msg, state),
    {noreply, state} = ekka_node_monitor:handle_info(info, state).

%%--------------------------------------------------------------------
%% Partition confirmation retries
%%--------------------------------------------------------------------

t_prune_removed_partitions(_) ->
    Former = 'former@127.0.0.1',
    Current = 'current@127.0.0.1',
    ok = meck:new(ekka_mnesia, [passthrough]),
    try
        ok = meck:expect(ekka_mnesia, schema_nodes, 0, [node(), Current, Former]),
        inject_partition(Former),
        inject_partition(Current),
        Both = lists:sort([Former, Current]),
        ?assertEqual(Both, ekka_node_monitor:partitions()),
        ok = meck:expect(ekka_mnesia, schema_nodes, 0, []),
        ?assertEqual(Both, ekka_node_monitor:partitions()),
        ok = meck:expect(ekka_mnesia, schema_nodes, 0, meck:raise(error, unavailable)),
        ?assertEqual(Both, ekka_node_monitor:partitions()),
        ok = meck:expect(ekka_mnesia, schema_nodes, 0, [node(), Current]),
        ?assertEqual([Current], ekka_node_monitor:partitions()),
        ok = meck:expect(ekka_mnesia, schema_nodes, 0, [node()]),
        ekka_node_monitor ! confirm_partition,
        _ = sys:get_state(ekka_node_monitor),
        ok = meck:expect(ekka_mnesia, schema_nodes, 0, [node(), Current, Former]),
        ?assertEqual([], ekka_node_monitor:partitions()),
        receive {autoheal_msg, _} -> ct:fail(stale_partition_report) after 0 -> ok end
    after
        [ekka_node_monitor ! {mnesia_system_event, {mnesia_up, N}} || N <- [Current, Former]],
        ok = meck:unload(ekka_mnesia)
    end.

t_confirm_before_merge_requires_conflicting_split(_Config) ->
    Peer = 'peer@127.0.0.1',
    Other = 'other@127.0.0.1',
    Joiner = 'joiner@127.0.0.1',
    ok = meck:new(ekka_mnesia, [passthrough]),
    try
        ok = meck:expect(ekka_mnesia, cluster_view, fun() -> {[node()], [Other, Peer]} end),
        ok = meck:expect(ekka_mnesia, schema_nodes, 0, [node(), Other, Peer]),
        inject_partition(Peer),
        Members = lists:sort([node(), Other, Peer, Joiner]),
        %% The joiner alone differs, the split is one-sided, or only Other disagrees.
        ok = ekka_node_monitor:confirm_before_merge(Joiner, [Peer], Members),
        ok = ekka_node_monitor:confirm_before_merge(Joiner, [node()], [node()]),
        ok = ekka_node_monitor:confirm_before_merge(Joiner, [Other], lists:delete(Peer, Members)),
        [Peer] = ekka_node_monitor:partitions(),
        receive {autoheal_msg, _} -> ct:fail(unexpected_report) after 0 -> ok end,
        ok = ekka_node_monitor:confirm_before_merge(Joiner, [Peer], lists:delete(Other, Members)),
        receive {autoheal_msg, {report_partition, _, _}} -> ok after 1000 -> ct:fail(no_report) end
    after
        ekka_node_monitor ! {mnesia_system_event, {mnesia_up, Peer}},
        ok = meck:unload(ekka_mnesia)
    end.

t_report_retry_log_tracks_stable_causes(_Config) ->
    inject_partition(node()),
    ekka_node_monitor ! confirm_partition,
    EventRef = receive {autoheal_msg, {report_partition, _, Event}} -> Event
               after 1000 -> ct:fail(no_initial_report)
               end,
    Test = self(),
    Filter = fun
        (#{level := Level, msg := {"Ekka(Monitor): event=autoheal_report " ++ _, [_, L, _, Cause | _]}}, _)
          when Cause =:= report_failed; Cause =:= report_rejected ->
            Test ! {retry_log, Level, L, Cause},
            ignore;
        (_, _) -> ignore
    end,
    Send = fun(Leader, Result) ->
        ekka_node_monitor ! {report_result, make_ref(), Leader, EventRef, [node()], Result}
    end,
    ok = logger:add_primary_filter(?MODULE, {Filter, undefined}),
    try
        A = 'first@127.0.0.1',
        B = 'second@127.0.0.1',
        Data = binary:copy(<<"x">>, 65536),
        lists:foreach(fun(_) ->
            Send(A, {badrpc, {'EXIT', {noproc, {gen_server, call, [make_ref(), Data]}}}}),
            Send(A, {badrpc, timeout}),
            Send(A, {error, {unexpected_reply, make_ref(), Data}})
        end, [1, 2]),
        {A, [_], Seen} = retry_log_state(),
        ?assertEqual([{report_failed, noproc}, {report_failed, timeout}, {report_rejected, other}],
                     lists:sort(maps:keys(Seen))),
        ?assert(lists:all(fun is_integer/1, maps:values(Seen))),
        Send(B, {badrpc, timeout}),
        {B, [_], _} = retry_log_state(),
        ?assertEqual([{critical, A, report_failed}, {critical, A, report_failed},
                      {critical, A, report_rejected}, {critical, B, report_failed}],
                     [{Level, Leader, Cause} || {retry_log, Level, Leader, Cause} <-
                         element(2, process_info(self(), messages))]),
        ok = clear_partitions(),
        ?assertEqual(undefined, retry_log_state())
    after
        ok = logger:remove_primary_filter(?MODULE)
    end.

retry_log_state() ->
    _ = ekka_node_monitor:partitions(),
    {dictionary, Dict} = process_info(whereis(ekka_node_monitor), dictionary),
    proplists:get_value({ekka_node_monitor, retry_log}, Dict).

t_confirm_retries_until_leader_ekka_available(_Config) ->
    DownLeader = 'fake-leader@127.0.0.1',
    ok = set_mocks(#{leader => DownLeader}),
    inject_partition(node()),
    receive {leader_checked, DownLeader} -> ok after 5000 -> ct:fail(no_first_confirm) end,
    FirstConfirm = erlang:monotonic_time(millisecond),
    ok = set_mocks(#{leader => node()}),
    receive {leader_checked, Local} when Local =:= node() -> ok
    after 5000 -> ct:fail(no_retry_confirm) end,
    %% The confirmation must wait for the retry timer, not fire immediately.
    ?assert(erlang:monotonic_time(millisecond) - FirstConfirm >= 2000),
    receive
        {autoheal_msg, {report_partition, Node, _}} ->
            ?assertEqual(node(), Node)
    after 2000 -> ct:fail(no_report_after_leader_recovery)
    end,
    %% The reporter keeps confirming until its own partition view clears.
    receive {leader_checked, Local2} when Local2 =:= node() -> ok
    after 4000 -> ct:fail(no_reconfirmation_after_report)
    end.

t_confirm_skipped_when_autoheal_disabled(_Config) ->
    inject_partition(node()),
    ok = wait_until(fun() -> ekka_node_monitor:partitions() =:= [node()] end, 50),
    ok = application:set_env(ekka, cluster_autoheal, false),
    receive {leader_checked, _} -> ct:fail(confirmed_despite_autoheal_disabled)
    after 4000 -> ok
    end,
    receive
        {autoheal_msg, {report_partition, _, _}} -> ct:fail(reported_despite_autoheal_disabled)
    after 0 -> ok
    end.

t_confirm_retry_stops_when_partition_cleared(_Config) ->
    DownLeader = 'fake-leader@127.0.0.1',
    ok = set_mocks(#{leader => DownLeader}),
    inject_partition(node()),
    receive {leader_checked, DownLeader} -> ok after 5000 -> ct:fail(no_first_confirm) end,
    ekka_node_monitor ! {mnesia_system_event, {mnesia_up, node()}},
    ok = wait_until(fun() -> ekka_node_monitor:partitions() =:= [] end, 50),
    ok = set_mocks(#{leader => node()}),
    receive
        {autoheal_msg, {report_partition, _, _}} -> ct:fail(report_after_partition_cleared)
    after 4000 -> ok
    end,
    receive {leader_checked, _} -> ct:fail(confirm_after_partition_cleared)
    after 0 -> ok
    end.

t_confirm_retry_stops_when_autoheal_disabled(_Config) ->
    DownLeader = 'fake-leader@127.0.0.1',
    ok = set_mocks(#{leader => DownLeader}),
    inject_partition(node()),
    receive {leader_checked, DownLeader} -> ok after 5000 -> ct:fail(no_first_confirm) end,
    ok = application:set_env(ekka, cluster_autoheal, false),
    ok = set_mocks(#{leader => node()}),
    receive
        {autoheal_msg, {report_partition, _, _}} -> ct:fail(report_after_autoheal_disabled)
    after 4000 -> ok
    end,
    receive {leader_checked, _} -> ct:fail(confirm_after_autoheal_disabled)
    after 0 -> ok
    end.

t_confirm_retry_uses_current_leader(_Config) ->
    DownLeader = 'fake-leader@127.0.0.1',
    set_mocks(#{leader => DownLeader}),
    inject_partition(node()),
    receive {leader_checked, DownLeader} -> ok after 5000 -> ct:fail(no_first_confirm) end,
    ok = set_mocks(#{leader => node()}),
    receive
        {autoheal_msg, {report_partition, Node, _}} ->
            ?assertEqual(node(), Node)
    after 6000 -> ct:fail(no_report_to_new_leader)
    end.

t_confirm_retry_coalesced(_Config) ->
    ok = set_mocks(#{leader => 'fake-leader@127.0.0.1'}),
    inject_partition(node()),
    inject_partition(node()),
    ok = wait_for_confirm_calls(2, 6000),
    ok = set_mocks(#{leader => node()}),
    receive
        {autoheal_msg, {report_partition, Node, _}} ->
            ?assertEqual(node(), Node)
    after 6000 -> ct:fail(no_report)
    end,
    receive
        {autoheal_msg, {report_partition, _, _}} -> ct:fail(duplicate_report)
    after 2000 -> ok
    end.

t_confirm_ignores_queued_retry_after_report(_Config) ->
    DownLeader = 'fake-leader@127.0.0.1',
    ok = set_mocks(#{leader => DownLeader}),
    inject_partition(node()),
    receive {leader_checked, DownLeader} -> ok after 5000 -> ct:fail(no_first_confirm) end,
    %% Suspend between callbacks, after the failed confirmation has armed its retry.
    ok = sys:suspend(ekka_node_monitor),
    try
        ok = set_mocks(#{leader => node()}),
        ekka_node_monitor ! confirm_partition,
        %% Let the three-second retry expire behind the ordinary confirmation.
        timer:sleep(3500)
    after
        ok = sys:resume(ekka_node_monitor)
    end,
    receive {autoheal_msg, {report_partition, _, _}} -> ok after 2000 -> ct:fail(no_report) end,
    %% Drain any second report already cast to the monitor itself.
    _ = ekka_node_monitor:partitions(),
    receive {autoheal_msg, {report_partition, _, _}} -> ct:fail(duplicate_report)
    after 0 -> ok
    end.

install_mocks() ->
    Test = self(),
    ok = meck:new(ekka_autoheal, [passthrough, no_link]),
    ok = meck:expect(ekka_autoheal, handle_msg, fun(Msg, Autoheal) ->
        Test ! {autoheal_msg, Msg},
        Autoheal
    end),
    ok = meck:new(ekka_membership, [passthrough, no_link]),
    ok = meck:expect(ekka_membership, leader, fun() ->
        Leader = mock(leader),
        Test ! {leader_checked, Leader},
        Leader
    end),
    ok.

set_mocks(Values) ->
    ok = persistent_term:put(?MOCK_STATE, maps:merge(mock_state(), Values)).

mock(Key) ->
    maps:get(Key, mock_state()).

mock_state() ->
    persistent_term:get(?MOCK_STATE).

inject_partition(Node) ->
    ekka_node_monitor ! {mnesia_system_event, {inconsistent_database, undefined, Node}}.

clear_partitions() ->
    ekka_node_monitor ! {mnesia_system_event, {mnesia_up, node()}},
    wait_until(fun() -> ekka_node_monitor:partitions() =:= [] end, 50).

wait_for_confirm_calls(0, _Timeout) ->
    ok;
wait_for_confirm_calls(N, Timeout) ->
    receive
        {leader_checked, 'fake-leader@127.0.0.1'} -> wait_for_confirm_calls(N - 1, Timeout)
    after Timeout -> ct:fail({missing_confirm_calls, N})
    end.

wait_until(_Fun, 0) ->
    ct:fail(wait_timeout);
wait_until(Fun, Retries) ->
    case Fun() of
        true ->
            ok;
        false ->
            timer:sleep(50),
            wait_until(Fun, Retries - 1)
    end.

