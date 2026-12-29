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

-module(ekka_autoheal_SUITE).

-include("ekka.hrl").
-include_lib("snabbkaffe/include/test_macros.hrl").

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").

all() -> ekka_ct:all(?MODULE).

init_per_suite(Config) ->
    ok = init_app_envs(node()),
    ok = ekka:start(),
    Config.

end_per_suite(_Config) ->
    ok = ekka:stop(),
    ekka_mnesia:ensure_stopped().

t_enabled(_Config) ->
    {true, 2000} = ekka_autoheal:enabled().

t_recovery_plan(_) ->
    Plan = fun ekka_autoheal:recovery_plan/2,
    ?assertEqual({}, Plan([a, b], [[b, a], [a, b]])),
    ?assertEqual({[a], [b]}, Plan([b, a], [[b], [a]])),
    ?assertEqual({[b, c], [a]}, Plan([a, b, c], [[a], [b, c], [c, b]])),
    [A, B, C] = [<<"a@host">>, <<"b@host">>, <<"c@host">>],
    ?assertEqual({[A, B], [C]}, Plan([A, B, C], [[A, B], [B, A], [C]])),
    ?assertEqual({[a, d], [b, c, e]},
                 Plan([c, d, a, e, b], [[b, c], [d, a], [d, a], [e], [c, b]])),
    ?assertEqual({[], [a, b, c, d]},
                 Plan([a, b, c, d], [[a, d], [b, c], [b, c, d], [a, c, d]])).

t_invalid_recovery_plan(_) ->
    Plan = fun ekka_autoheal:recovery_plan/2,
    ?assertEqual({}, Plan([], [])),
    ?assertEqual({}, Plan([a, a], [[a], [a]])),
    ?assertEqual({}, Plan([a, b], [[a]])),
    ?assertEqual({}, Plan([a, b], [[a], [a]])),
    ?assertEqual({}, Plan([a, b], [[a, a], [b]])),
    ?assertEqual({}, Plan([a, b], [[a], [b, c]])),
    ?assertEqual({}, Plan([a, <<"b">>], [[a], [<<"b">>]])),
    ?assertEqual({}, Plan([a, b], [[a], [b | invalid]])),
    ?assertEqual({}, Plan([a, b], [[a], unknown])).

t_status(_) ->
    ?assertEqual({on, idle}, ekka_node_monitor:autoheal_status()),
    Heal = ekka_autoheal:init(),
    ?assertEqual({healing, idle}, ekka_autoheal:status([peer], Heal)),
    ?assertEqual({healing, running}, ekka_autoheal:status([], setelement(4, Heal, self()))),
    Timer = erlang:start_timer(60000, self(), test),
    Scheduled = setelement(5, Heal, Timer),
    ?assertMatch({healing, {scheduled, _}}, ekka_autoheal:status([], Scheduled)),
    _ = erlang:cancel_timer(Timer),
    ?assertEqual({healing, idle}, ekka_autoheal:status([], Scheduled)).

t_removed_partition_peer(_) ->
    [A, B] = Nodes = lists:map(fun start_slave_node/1, [stale_a, stale_b]),
    try
        ok = erpc:call(B, ekka, join, [A]),
        ok = disable_autoheal(A),
        ok = inject_partition(A, B),
        ok = ekka_ct:stop_slave(B),
        ok = wait_until(fun() -> erpc:call(A, ekka_mnesia, running_nodes, []) =:= [A] end, 100),
        ?assertEqual([B], erpc:call(A, ekka_node_monitor, partitions, [])),
        ok = erpc:call(A, ekka, force_leave, [B]),
        ok = erpc:call(A, application, set_env, [ekka, cluster_autoheal, true]),
        ?assertEqual({on, idle}, erpc:call(A, ekka_node_monitor, autoheal_status, [])),
        ?assertEqual([], erpc:call(A, ekka_node_monitor, partitions, []))
    after
        [ekka_ct:stop_slave(N) || N <- Nodes, lists:member(N, nodes())]
    end.

t_autoheal(_Config) ->
    [N1,N2,N3] = Nodes = lists:map(fun start_slave_node/1, [n1,n2,n3]),
    try
        %% Create cluster
        ok = rpc:call(N2, ekka, join, [N1]),
        ok = rpc:call(N3, ekka, join, [N1]),
        ok = erpc:call(N3, ekka, callback, [schema_cleanup, fun ekka_mnesia_SUITE:reject_cleanup/2]),
        Marker = filename:join([rpc:call(N3, ekka_mnesia, data_dir, []), "app_data", "marker"]),
        ok = filelib:ensure_dir(Marker),
        ok = file:write_file(Marker, <<"before autoheal">>),
        ?check_trace(
            begin
                %% Simulate netsplit
                true = rpc:cast(N3, net_kernel, disconnect, [N1]),
                true = rpc:cast(N3, net_kernel, disconnect, [N2]),
                ok = timer:sleep(1000),
                %% SplitView: {[N1,N2], [N3]}
                [N1,N2] = rpc:call(N1, ekka, info, [running_nodes]),
                [N3] = rpc:call(N1, ekka, info, [stopped_nodes]),
                [N1,N2] = rpc:call(N2, ekka, info, [running_nodes]),
                [N3] = rpc:call(N2, ekka, info, [stopped_nodes]),
                [N3] = rpc:call(N3, ekka, info, [running_nodes]),
                [N1,N2] = rpc:call(N3, ekka, info, [stopped_nodes]),
                %% Simulate autoheal crash, to verify autoheal tolerates it.
                snabbkaffe_nemesis:inject_crash(
                    ?match_event(#{?snk_kind := "Healing cluster partition"}),
                    snabbkaffe_nemesis:recover_after(1),
                    ?MODULE
                ),
                %% Wait for autoheal (the injected crash costs one extra
                %% confirmation and planner round).
                ok = timer:sleep(20000),
                [N1,N2,N3] = rpc:call(N1, ekka, info, [running_nodes]),
                [N1,N2,N3] = rpc:call(N2, ekka, info, [running_nodes]),
                [N1,N2,N3] = rpc:call(N3, ekka, info, [running_nodes]),
                ?assertEqual({ok, <<"before autoheal">>}, file:read_file(Marker)),
                rpc:call(N1, ekka, leave, []),
                rpc:call(N2, ekka, leave, []),
                rpc:call(N3, ekka, leave, [])
            end,
            fun(Trace) ->
                ?assertMatch(
                    [#{need_reboot := [N3]}],
                    ?of_kind("Healing cluster partition", Trace)
                ),
                ?assertMatch([_ | _], ?of_kind(snabbkaffe_crash, Trace))
            end
        )
    after
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes),
        snabbkaffe:stop()
    end.

%%--------------------------------------------------------------------
%% Reports that arrive while a heal worker is busy must be retained and used after the
%% worker exits. A split view still found by the planner wins; a complete view makes the
%% retained reporters the heal targets.
%%--------------------------------------------------------------------

t_data_plan_heals_retained_reporters(_Config) ->
    Setup = fun([_N1, _N2, N3]) -> install_handoff_mock(N3) end,
    with_reported_heal([ah_keep1, ah_keep2, ah_keep3], fun complete_view/2, 2, Setup,
                       fun([N1, N2, N3]) ->
                           expect_heals([N3, N1, N2]),
                           receive
                               {handoff, N3, [N1, N2], [{ekka_autoheal, reported_heal}]} -> ok
                           after 5000 ->
                               error(no_coordinator_handoff)
                           end
                       end).

t_legacy_listener_retry_continues_handoff(_Config) ->
    Test = self(),
    Setup = fun([A, B, _]) ->
        ok = watch_recovery_logs(A),
        ok = rpc:call(B, meck, expect, [ekka_cluster, heal, fun(shutdown_and_reboot) ->
            notify_heal(Test),
            {error, {application_restart_failed, {listener_start_retrying, eaddrinuse}}}
        end])
    end,
    with_reported_heal([ah_old1, ah_old2, ah_old3], fun complete_view/2, 3, Setup,
        fun([A, B, C]) ->
            expect_heals([C, B, C, A]),
            %% The filter was installed during the first RPC.
            expect_finish(autoheal_rpc, [{target, C}, {result, membership_confirmed}]),
            expect_finish(autoheal_worker, [{kind, partition}, {result, done}]),
            Id = expect_worker(A, handoff, [B, C]),
            expect_rpc(Id, B, 1, membership_confirmed, listener_start_retrying),
            expect_rpc(Id, C, 1, membership_confirmed, none),
            expect_event(autoheal_dispatch, [{kind, handoff}, {to, C}, {targets, [A]}, {result, accepted}]),
            expect_finish(autoheal_worker, [{run_id, Id}, {result, handed_off}])
        end).

t_unconfirmed_reporter_stops_batch(_Config) ->
    Test = self(),
    Setup = fun([A, _, _]) ->
        ok = rpc:call(A, meck, expect, [ekka_cluster, heal, fun(shutdown_and_reboot) ->
            notify_heal(Test),
            exit(unknown_heal_outcome)
        end])
    end,
    with_reported_heal([ah_unc1, ah_unc2, ah_unc3], fun complete_view/2, 2, Setup,
        fun([A, _, C]) -> expect_heals([C, A]) end).

t_unknown_result_after_refusal_stops_reported_heal(_Config) ->
    Test = self(),
    with_heal_cluster([ah_mix1, ah_mix2, ah_mix3], fun complete_view/2, fun([A, B, C]) ->
        mock_heal(A, Test, fun(1) -> {error, {guard_refused, busy}}; (_) -> ok end),
        ok = rpc:call(B, meck, new, [ekka_cluster, [passthrough, no_link]]),
        mock_heal(C, Test, fun(_) -> ok end),
        %% Hold a fresh report on the worker so its failure is observable at the monitor.
        watch_recovery_logs(C),
        ok = rpc:call(B, meck, expect, [ekka_cluster, heal, fun(shutdown_and_reboot) ->
            Test ! {unknown_target, self()},
            receive release -> exit(unknown_heal_outcome) end
        end]),
        Marker = {ekka_autoheal, reported_heal},
        ok = rpc:call(C, ekka_autoheal, continue_heal, [[A, B, C], [Marker], 10, 3]),
        expect_heal_calls([A]),
        Worker = receive {unknown_target, Pid} -> Pid after 5000 -> ct:fail(no_second_target) end,
        report_partitions(C, [B]),
        Worker ! release,
        receive
            {autoheal_log, "Autoheal on " ++ _,
             [C, {reported_heal_stopped, [{A, {error, {guard_refused, busy}}},
                                          {B, {badrpc, _}}], [C]}, [B]]} -> ok
        after 5000 -> ct:fail(batch_failure_lost)
        end,
        ?assertEqual(1, rpc:call(A, meck, num_calls, [ekka_cluster, heal, 1])),
        ?assertEqual(0, rpc:call(C, meck, num_calls, [ekka_cluster, heal, 1]))
    end).

t_handoff_retries_monitor_startup(_Config) ->
    Setup = fun([_, _, C]) ->
        ok = rpc:call(C, meck, new, [ekka_autoheal, [passthrough, no_link]]),
        ok = rpc:call(C, meck, expect, [ekka_autoheal, continue_heal, 4,
            meck:seq([{error, monitor_not_ready}, meck:passthrough()])])
    end,
    with_reported_heal([ah_boot1, ah_boot2, ah_boot3], fun complete_view/2, 3, Setup,
        fun([A, B, C]) ->
            expect_heals([C, B, C, A]),
            assert_dispatch_logs_cleared(A),
            ?assertEqual(2, rpc:call(C, meck, num_calls, [ekka_autoheal, continue_heal, '_']))
        end).

t_dispatch_refusals_rotate_candidates(_Config) ->
    Test = self(),
    with_heal_cluster([rot_a, rot_b, rot_c], fun complete_view/2, fun([A, B, C] = Nodes) ->
        ok = wait_until(fun() -> leader_agrees(Nodes, A) end, 100),
        ok = watch_recovery_logs(A),
        ok = mock_heal(A, Test, fun(_) -> ok end),
        First = rpc:call(A, ekka_membership, coordinator, [[B, C]]),
        [Last] = [B, C] -- [First],
        [ok = rpc:call(N, meck, new, [ekka_autoheal, [passthrough, no_link]]) || N <- [B, C]],
        ok = rpc:call(First, meck, expect, [ekka_autoheal, continue_heal, 4, {error, busy}]),
        Replies = [{error, disabled}, {error, disabled}, meck:passthrough()],
        ok = rpc:call(Last, meck, expect, [ekka_autoheal, continue_heal, 4, meck:seq(Replies)]),
        ok = rpc:call(A, ekka_autoheal, accept_retained_reports, [[A]]),
        expect_heals([A]),
        [?assertEqual(3, rpc:call(N, meck, num_calls, [ekka_autoheal, continue_heal, '_'])) || N <- [B, C]],
        expect_event(autoheal_dispatch, [{to, First}, {result, busy}]),
        expect_event(autoheal_dispatch, [{to, Last}, {result, refused}, {reason, disabled}]),
        expect_event(autoheal_dispatch, [{result, waiting}, {reason, no_coordinator}]),
        expect_event(autoheal_dispatch, [{to, Last}, {result, accepted}]),
        assert_dispatch_logs_cleared(A)
    end).

assert_dispatch_logs_cleared(Node) ->
    Monitor = rpc:call(Node, erlang, whereis, [ekka_node_monitor]),
    {dictionary, Dict} = rpc:call(Node, erlang, process_info, [Monitor, dictionary]),
    ?assertNot(lists:keymember({ekka_autoheal, dispatch_wait}, 1, Dict)),
    ?assertNot(lists:keymember({ekka_autoheal, dispatch_retry_log}, 1, Dict)).

t_dispatch_retry_log_bound(_Config) ->
    State = ekka_autoheal:init(),
    Key = {ekka_autoheal, dispatch_retry_log},
    Retry = fun(I) ->
        Peer = list_to_atom("coord" ++ integer_to_list(I) ++ "@localhost"),
        Msg = {dispatch_retry_log, partition, Peer, [node()], 0, 0, busy, busy},
        State = ekka_autoheal:handle_msg(Msg, State)
    end,
    lists:foreach(Retry, lists:seq(1, 32)),
    {partition, Targets, Seen} = Full = get(Key),
    ?assertEqual(32, map_size(Seen)),
    lists:foreach(Retry, lists:seq(33, 65)),
    ?assertEqual(Full, get(Key)),
    %% Expire the window without waiting a minute.
    put(Key, {partition, Targets, maps:map(fun(_, Time) -> Time - 60000 end, Seen)}),
    Retry(33),
    {partition, Targets, Fresh} = erase(Key),
    ?assertEqual([{'coord33@localhost', busy}], maps:keys(Fresh)).

t_dispatch_wait_spans_planner_retries(_Config) ->
    Test = self(),
    with_heal_cluster([wait_a, wait_b, wait_c], fun complete_view/2, fun([A, B, C] = Nodes) ->
        ok = wait_until(fun() -> leader_agrees(Nodes, A) end, 100),
        ok = watch_recovery_logs(A),
        [ok = mock_heal(N, Test, fun(_) -> ok end) || N <- [A, B]],
        ok = rpc:call(A, meck, new, [ekka_autoheal, [passthrough, no_link]]),
        ok = rpc:call(C, meck, new, [ekka_autoheal, [passthrough, no_link]]),
        %% The fourth refusal reaches a new dispatch worker.
        Wait = {error, monitor_not_ready},
        Replies = lists:duplicate(4, Wait) ++ [{error, timeout}, Wait, meck:passthrough()],
        ok = rpc:call(C, meck, expect, [ekka_autoheal, continue_heal, 4, meck:seq(Replies)]),
        ok = rpc:call(A, ekka_autoheal, accept_retained_reports, [[A, B]]),
        Fields = [{node, A}, {kind, handoff}, {to, C}, {targets, [A, B]}],
        Waiting = [{result, waiting}, {reason, monitor_not_ready} | Fields],
        expect_event(autoheal_dispatch, Waiting),
        expect_event(autoheal_dispatch, [{result, waiting}, {reason, no_coordinator}]),
        expect_event(autoheal_dispatch, [{result, unconfirmed}, {reason, timeout} | Fields]),
        %% An unconfirmed dispatch ends this plan. A fresh report starts a new wait.
        Exit = {'EXIT', '_', {dispatch_result, unknown}},
        ok = rpc:call(A, meck, wait, [ekka_autoheal, handle_msg, [Exit, '_'], 3000]),
        ok = rpc:call(A, ekka_autoheal, accept_retained_reports, [[A, B]]),
        expect_event(autoheal_dispatch, Waiting),
        expect_event(autoheal_dispatch, [{result, accepted} | Fields]),
        ?assertEqual(7, rpc:call(C, meck, num_calls, [ekka_autoheal, continue_heal, '_'])),
        expect_heals([A, B])
    end).

t_late_plan_uses_normal_heal(_Config) ->
    with_reported_heal([ah_late1, ah_late2, ah_late3], fun late_view/2, 2,
                       fun(_Nodes) -> ok end,
                       fun([_N1, N2, N3]) ->
                           expect_heals([N3, N2])
                       end).

%% Every running node reported. The runtime coordinator is healed last, by a worker of a
%% peer that was healed first, through the existing continue_heal/4 entry point.
t_all_reporters_handoff(_Config) ->
    Setup = fun([_N1, _N2, N3]) -> install_handoff_mock(N3) end,
    with_reported_heal([ah_all1, ah_all2, ah_all3], fun complete_view/2, 3, Setup,
                       fun([N1, N2, N3]) ->
                           expect_heals([N3, N2, N3, N1]),
                           receive
                               {handoff, N3, [N1], [{ekka_autoheal, reported_heal}, N2, N3]} -> ok
                           after 5000 ->
                               error(no_handoff)
                           end
                       end).

t_reported_heal_retries_guard_refusal_in_complete_view(_Config) ->
    Test = self(),
    Setup = fun([N1, _N2, N3]) ->
        ok = watch_recovery_logs(N3),
        ok = rpc:call(N1, meck, expect, [ekka_cluster, heal, fun(shutdown_and_reboot) ->
            notify_heal(Test),
            case persistent_term:get({?MODULE, refused_once}, false) of
                false ->
                    persistent_term:put({?MODULE, refused_once}, true),
                    {error, {guard_refused, busy}};
                true ->
                    ok
            end
        end])
    end,
    with_reported_heal([ah_refused1, ah_refused2, ah_refused3], fun complete_view/2, 2, Setup,
        fun([N1, N2, N3]) ->
            expect_heals([N3, N1, N2, N1]),
            Id = expect_worker(N3, reported, [N1, N2]),
            expect_rpc(Id, N1, 1, refused, busy),
            expect_rpc(Id, N2, 1, membership_confirmed, none),
            expect_rpc(Id, N1, 2, membership_confirmed, none),
            expect_finish(autoheal_worker, [{run_id, Id}, {result, done}])
        end).

t_replans_report_from_already_healed_target(_Config) ->
    Test = self(),
    Setup = fun([_N1, N2, _N3]) -> install_blocking_heal(N2, Test) end,
    with_reported_heal([ah_fresh1, ah_fresh2, ah_fresh3], fun complete_view/2, 2, Setup,
                       fun([N1, N2, N3]) ->
                           expect_heal_calls([N3, N1, N2]),
                           Worker = receive
                               {heal_started, N2, Pid} -> Pid
                           after 5000 -> error(no_second_heal_start)
                           end,
                           report_partitions(N3, [N1]),
                           Worker ! release,
                           expect_heals([N1])
                       end).

t_failed_heal_warns_about_pending_reports(_Config) ->
    Test = self(),
    with_heal_cluster([ah_warn1, ah_warn2, ah_warn3], fun complete_view/2,
        fun([Leader, Reporter, Target]) ->
            Filter = fun
                (#{level := warning, msg := {"Ekka(Autoheal): Autoheal on " ++ _ = Format, Args}}, _) ->
                    Test ! {delivery_warning, Format, Args},
                    ignore;
                (_, _) ->
                    ignore
            end,
            ok = rpc:call(Leader, logger, add_primary_filter, [?MODULE, {Filter, undefined}]),
            mock_heal(Target, Test, fun(_) ->
                Test ! {heal_started, node(), self()},
                receive release -> {error, startup_failed} end
            end),
            Run = fun(Reports) ->
                ok = ekka_node_monitor:cast(Leader, {heal_cluster, [Target], []}),
                Worker = receive {heal_started, Target, Pid} -> Pid
                         after 5000 -> error(no_heal_start) end,
                report_partitions(Leader, Reports),
                Worker ! release,
                expect_heals([Target])
            end,
            Run([]),
            receive
                {delivery_warning, _, _} -> ct:fail(warning_without_pending_reports)
            after 0 -> ok
            end,
            Run([Reporter, Reporter]),
            receive
                {delivery_warning, Format, Args} ->
                    ?assertEqual([Leader, [{Target, {error, startup_failed}}], [Reporter]], Args),
                    Message = io_lib:format(Format, Args),
                    ?assertNotEqual(nomatch, string:find(Message, "Verify cross-node MQTT delivery in both directions"))
            after 5000 -> ct:fail(missing_delivery_warning)
            end
        end).

t_single_peer_heal_waits_for_connectivity(_Config) ->
    Test = self(),
    with_failed_target_cluster([ah_stop1, ah_stop2, ah_stop3],
        fun([A, B, C] = Nodes) ->
            watch_recovery_logs(A, info),
            mock_heal(A, Test, fun(_) -> ok end),
            mock_heal(B, Test, fun(_) -> ok end),
            ok = rpc:call(C, meck, expect, [ekka_mnesia, cluster_view, fun() -> {[], Nodes} end]),
            ok = rpc:call(A, meck, expect, [ekka_mnesia, cluster_view, fun() ->
                Key = {?MODULE, c_stopped_observed},
                case application:get_env(ekka, Key, false) of
                    false ->
                        ok = application:set_env(ekka, Key, true),
                        Test ! stale_membership_view,
                        {[A, C], [B]};
                    true -> {[A], [B, C]}
                end
            end]),
            ok = rpc:call(B, meck, expect, [ekka_mnesia, cluster_view, fun() ->
                Test ! {peer_view_requested, self()},
                receive reply -> {[B], [A, C]} end
            end]),
            report_partitions(A, [A]),
            ok = ekka_node_monitor:cast(A, {heal_cluster, [C], []}),
            expect_heal_calls([C]),
            Worker = receive {heal_started, C, Pid} -> Pid
                     after 5000 -> ct:fail(no_initial_heal) end,
            report_partitions(A, [A, B]),
            receive
                {autoheal_log, "Deferring a heal planner run" ++ _, []} -> ok
            after 5000 -> ct:fail(planner_not_deferred)
            end,
            Worker ! {release, stopped_target_error()},
            receive stale_membership_view -> ok after 5000 -> ct:fail(no_membership_check) end,
            receive
                {autoheal_log, "Autoheal on " ++ _, [A, B, C, {stopped_node_still_running, A, C}]} -> ok
            after 5000 -> ct:fail(no_peer_wait_warning)
            end,
            receive {peer_view_requested, _} -> ct:fail(queried_peer_before_c_stop_visible) after 500 -> ok end,
            First = await_peer_view(5000),
            report_partitions(A, [C]),
            Second = await_peer_view(10000),
            receive
                {autoheal_log, "Autoheal on " ++ _, [A, B, C, {peer_view_unavailable, timeout}]} -> ok
            after 5000 -> ct:fail(no_peer_timeout_warning)
            end,
            First ! reply,
            Second ! reply,
            receive
                {autoheal_log, "Autoheal on " ++ _,
                 [A, B, C, {[A], [B, C]}, {[B], [A, C]}]} -> ok
            after 5000 -> ct:fail(no_peer_heal_dispatch_log)
            end,
            expect_heal_calls([B]),
            receive
                {autoheal_log, "Heal of " ++ _, [B, A, C]} -> ok
            after 5000 -> ct:fail(no_restart_instruction)
            end,
            receive
                {autoheal_log, "Heal worker exited; planning again for retained report(s)" ++ _, [[C]]} -> ok
            after 5000 -> ct:fail(new_report_not_retained)
            end,
            expect_heals([])
        end).

t_single_peer_heal_does_not_retry_refusal(_Config) ->
    single_peer_heal_failure([ah_bref1, ah_bref2, ah_bref3],
        fun(_) -> {error, {guard_refused, busy}} end, {guard_refused, busy}).

t_repeated_peer_reports_only_warn_after_complete_view(_Config) ->
    with_repeated_peer_reports([ah_dup1, ah_dup2, ah_dup3], fun([A, B, _C] = Nodes) ->
        Complete = fun() -> {Nodes, []} end,
        [ok = rpc:call(N, meck, expect, [ekka_mnesia, cluster_view, Complete]) || N <- Nodes],
        Reporters = lists:sort([A, B]),
        receive
            {autoheal_log, "Membership view is complete after peer recovery" ++ _, [Reporters]} -> ok;
            {heal_called, Node} -> ct:fail({unexpected_heal, Node})
        after 7000 -> ct:fail(no_recheck_warning)
        end,
        expect_heals([])
    end).

t_repeated_peer_reports_allow_heal_of_visible_split(_Config) ->
    with_repeated_peer_reports([ah_vdup1, ah_vdup2, ah_vdup3], fun([A, B, C]) ->
        ok = rpc:call(A, meck, new, [ekka_membership, [passthrough, no_link]]),
        ok = rpc:call(A, meck, expect, [ekka_membership, is_converged, 0,
                                        meck:seq([false, false, meck:passthrough()])]),
        install_majority_view(A, B, C),
        Reporters = lists:sort([A, B]),
        receive
            {autoheal_log, "Autoheal on ~p stopped planning" ++ _, [A, Reporters, [_ | _]]} -> ok
        after 5000 -> ct:fail(no_leader_wait)
        end,
        receive
            {autoheal_log, "Autoheal on ~p stopped planning" ++ _, [A, Reporters, _]} ->
                ct:fail(repeated_leader_wait);
            {autoheal_log, "Autoheal on ~p is planning" ++ _, [A, Reporters, [_ | _]]} -> ok
        after 7000 -> ct:fail(no_visible_split_warning)
        end,
        expect_heal_calls([C]),
        receive
            {heal_started, C, Pid} -> Pid ! {release, ok}
        after 5000 -> ct:fail(no_visible_split_heal)
        end,
        expect_heals([])
    end).

t_peer_recheck_forwards_other_reports_to_leader(_Config) ->
    Test = self(),
    BeforeCompletion = fun([A, B, C]) ->
        ok = rpc:call(A, meck, new, [ekka_membership, [passthrough, no_link]]),
        ok = rpc:call(A, meck, expect, [ekka_membership, leader, fun() -> B end]),
        ok = rpc:call(B, meck, new, [ekka_autoheal, [passthrough, no_link]]),
        ok = rpc:call(B, meck, expect, [ekka_autoheal, accept_retained_reports,
            fun(Reports, _Receipt) ->
                Test ! {forwarded, Reports},
                {ok, self()}
            end]),
        report_partitions(A, [A, B, C])
    end,
    with_repeated_peer_reports([ah_mdup1, ah_mdup2, ah_mdup3], BeforeCompletion,
        fun([A, B, C]) ->
            receive
                {forwarded, Reports} -> ?assertEqual([C], Reports)
            after 5000 -> ct:fail(other_report_not_forwarded)
            end,
            install_majority_view(A, B, C),
            Reporters = lists:sort([A, B]),
            receive
                {autoheal_log, "Autoheal on " ++ _, [A, B, Reporters, [_ | _]]} -> ok;
                {heal_called, Node} -> ct:fail({old_leader_dispatched_heal, Node})
            after 5000 -> ct:fail(no_leader_change_warning)
            end,
            expect_heals([])
        end).

install_majority_view(A, B, C) ->
    Majority = fun() -> {[A, B], [C]} end,
    [ok = rpc:call(N, meck, expect, [ekka_mnesia, cluster_view, Majority]) || N <- [A, B]],
    ok = rpc:call(C, meck, expect, [ekka_mnesia, cluster_view, fun() -> {[C], [A, B]} end]).

t_cancelled_peer_recheck_warns_about_reporters(_Config) ->
    with_repeated_peer_reports([ah_xdup1, ah_xdup2, ah_xdup3], fun([A, B, C]) ->
        fail_cluster_heal(A, C, {heal_cluster, [C], []}, [C], [], {error, startup_failed}),
        Reporters = lists:sort([A, B]),
        receive
            {autoheal_log, "Membership recheck after peer recovery was cancelled" ++ _, [Reporters]} -> ok
        after 5000 -> ct:fail(no_cancelled_recheck_warning)
        end,
        expect_heals([])
    end).

with_repeated_peer_reports(Names, Check) ->
    with_repeated_peer_reports(Names, fun([A, B, _C]) -> report_partitions(A, [A, B]) end, Check).

with_repeated_peer_reports(Names, BeforeCompletion, Check) ->
    Test = self(),
    with_failed_target_cluster(Names, fun([A, B, C] = Nodes) ->
        watch_recovery_logs(A),
        mock_heal(A, Test, fun(_) -> ok end),
        mock_heal(B, Test, fun
            (1) ->
                Test ! {peer_heal_in_flight, self()},
                receive complete -> ok end;
            (_) -> ok
        end),
        ok = rpc:call(C, meck, expect, [ekka_mnesia, cluster_view, fun() -> {[], Nodes} end]),
        fail_cluster_heal(A, C, {heal_cluster, [C], []}, [C], [A, B], stopped_target_error()),
        expect_heal_calls([B]),
        Peer = receive {peer_heal_in_flight, Pid} -> Pid after 5000 -> ct:fail(no_peer_heal) end,
        BeforeCompletion(Nodes),
        Peer ! complete,
        receive
            {autoheal_log, "Membership recheck after peer recovery is waiting" ++ _,
             [_, {view_unavailable, {invalid_cluster_views, [C]}}]} -> ok
        after 5000 -> ct:fail(no_recheck_while_c_stopped)
        end,
        Check(Nodes)
    end).

t_disable_autoheal_before_peer_rpc(_Config) ->
    Test = self(),
    with_failed_target_cluster([ah_dis1, ah_dis2, ah_dis3], fun([A, B, C]) ->
        watch_recovery_logs(A),
        mock_heal(B, Test, fun(_) -> ok end),
        ok = rpc:call(B, meck, expect, [ekka_mnesia, cluster_view, fun() ->
            Test ! {peer_view_requested, self()},
            receive reply -> {[B], [A, C]} end
        end]),
        fail_cluster_heal(A, C, {heal_cluster, [C], []}, [C], [A, B], stopped_target_error()),
        Query = await_peer_view(5000),
        ok = rpc:call(A, application, set_env, [ekka, cluster_autoheal, false]),
        Query ! reply,
        receive
            {autoheal_log, "Cannot heal " ++ _, [B, A, C, autoheal_disabled]} -> ok;
            {heal_called, Node} -> ct:fail({heal_after_autoheal_disabled, Node})
        after 5000 -> ct:fail(no_disabled_log)
        end,
        expect_heals([])
    end).

t_single_peer_heal_does_not_retry_timeout(_Config) ->
    single_peer_heal_failure([ah_btime1, ah_btime2, ah_btime3],
        fun(_) -> receive release -> ok end end, {badrpc, timeout}).

t_single_peer_heal_after_retrying_same_target(_Config) ->
    with_failed_target_cluster([ah_retryc1, ah_retryc2, ah_retryc3],
        fun([A, B, C]) ->
            watch_recovery_logs(A),
            mock_heal(B, self(), fun(_) -> ok end),
            MajorityView = fun() -> {[A, B], [C]} end,
            [ok = rpc:call(N, meck, expect, [ekka_mnesia, cluster_view, MajorityView]) || N <- [A, B]],
            fail_cluster_heal(A, C, {heal_cluster, [C], []}, [C], [A, B], {error, {guard_refused, busy}}),
            Worker = receive {heal_started, C, Pid} -> Pid after 5000 -> ct:fail(no_c_retry) end,
            Worker ! {release, stopped_target_error()},
            View = {[A, B], [C]},
            receive
                {autoheal_log, "Autoheal on " ++ _, [A, B, C, View, View]} -> ok
            after 5000 -> ct:fail(no_peer_heal_dispatch_warning)
            end,
            expect_heals([C, B])
        end).

t_single_peer_heal_skips_peer_already_healed_during_retry(_Config) ->
    with_failed_target_cluster([ah_expand1, ah_expand2, ah_expand3],
        fun([A, B, C]) ->
            mock_heal(B, self(), fun(_) -> ok end),
            Refusal = {error, {guard_refused, busy}},
            fail_cluster_heal(A, C, {heal_cluster, [C], []}, [C], [A, B], Refusal),
            Second = receive {heal_started, C, Pid2} -> Pid2 after 5000 -> ct:fail(no_c_retry) end,
            expect_heal_calls([B, C]),
            Second ! {release, Refusal},
            Third = receive {heal_started, C, Pid3} -> Pid3 after 5000 -> ct:fail(no_final_c_retry) end,
            Third ! {release, stopped_target_error()},
            expect_heals([C])
        end).

t_single_peer_heal_requires_three_members(_Config) ->
    with_failed_target_cluster([ah_four1, ah_four2, ah_four3, ah_four4],
        fun([A, B, C, _D] = Nodes) ->
            watch_recovery_logs(A),
            mock_heal(A, self(), fun(_) -> ok end),
            mock_heal(B, self(), fun(_) -> ok end),
            fail_cluster_heal(A, C, {heal_cluster, [C], []}, [C], [A, B], stopped_target_error()),
            Expected = lists:sort([A, B, C]),
            Actual = lists:sort(Nodes),
            receive
                {autoheal_log, "Autoheal on " ++ _, [A, Expected, Actual]} -> ok
            after 5000 -> ct:fail(no_membership_mismatch_warning)
            end,
            expect_heals([])
        end).

t_single_peer_heal_requires_reports_and_confirmed_stop(_Config) ->
    with_failed_target_cluster([ah_elig1, ah_elig2, ah_elig3],
        fun([A, B, C]) ->
            watch_recovery_logs(A),
            mock_heal(A, self(), fun(_) -> ok end),
            mock_heal(B, self(), fun(_) -> ok end),
            fail_cluster_heal(A, C, {heal_cluster, [C], []}, [C], [B], stopped_target_error()),
            receive
                {autoheal_log, "Autoheal on " ++ _, [A, C, [B]]} -> ok
            after 5000 -> ct:fail(no_missing_report_warning)
            end,
            expect_heals([]),
            Unconfirmed = {error, {application_restart_failed,
                                   {listener_retry_cleanup_failed, listener_busy, mnesia_stopping}}},
            fail_cluster_heal(A, C, {heal_cluster, [C], []}, [C], [A, B], Unconfirmed),
            expect_heals([]),
            fail_cluster_heal(A, C, {heal_cluster, [B, C], []}, [B, C], [A, B], stopped_target_error()),
            expect_heals([]),
            Legacy = {heal_partition, [{[A, B], [C]}, {[C], [A, B]}]},
            fail_cluster_heal(A, C, Legacy, [C], [A, B], stopped_target_error()),
            expect_heals([])
        end).

single_peer_heal_failure(Names, Heal, Reason) ->
    with_failed_target_cluster(Names, fun([A, B, C]) ->
        watch_recovery_logs(A),
        mock_heal(A, self(), fun(_) -> ok end),
        mock_heal(B, self(), Heal),
        fail_cluster_heal(A, C, {heal_cluster, [C], []}, [C], [A, B], stopped_target_error()),
        expect_heal_calls([B]),
        Wording = case Reason of
                      {badrpc, _} -> "was not confirmed";
                      _ -> "failed after"
                  end,
        receive
            {autoheal_log, "Heal of " ++ _, [B, A, C]} -> ct:fail(unexpected_restart_instruction);
            {autoheal_log, "Heal of " ++ _ = Format, [B, A, C, Reason]} ->
                ?assertNotEqual(nomatch, string:find(Format, Wording))
        after 35000 -> ct:fail(no_peer_heal_failure_log)
        end,
        expect_heals([])
    end).

t_heal_worker_log(_Config) ->
    Test = self(),
    with_heal_cluster([log_a, log_b, log_c], fun complete_view/2, fun([A, B, C]) ->
        ok = watch_recovery_logs(A),
        mock_heal(B, Test, fun(_) -> ok end),
        mock_heal(C, Test, fun(_) -> {badrpc, timeout} end),
        ok = ekka_node_monitor:cast(A, {heal_cluster, [B, C], []}),
        Id = expect_worker(A, partition, [B, C]),
        expect_rpc(Id, B, 1, membership_confirmed, none),
        expect_rpc(Id, C, 1, unconfirmed, timeout),
        expect_finish(autoheal_worker, [{run_id, Id}, {result, failed}, {reason, timeout}]),
        expect_heal_calls([B, C])
    end).

t_heal_replanned_log(_Config) ->
    Test = self(),
    with_heal_cluster([replan_log_a, replan_log_b], fun complete_view/2, fun([A, B]) ->
        ok = watch_recovery_logs(A),
        mock_heal(B, Test, fun(_) -> {error, {guard_refused, busy}} end),
        ok = ekka_node_monitor:cast(A, {heal_cluster, [B], []}),
        Id = expect_worker(A, partition, [B]),
        expect_rpc(Id, B, 1, refused, busy),
        expect_finish(autoheal_worker, [{run_id, Id}, {result, no_targets}]),
        ?assertEqual(1, rpc:call(B, meck, num_calls, [ekka_cluster, heal, 1]))
    end).

t_heal_worker_crash_log(_Config) ->
    Node = start_slave_node(heal_crash_log),
    try
        ok = watch_recovery_logs(Node),
        Monitor = rpc:call(Node, erlang, whereis, [ekka_node_monitor]),
        ok = ekka_node_monitor:cast(Node, {heal_partition, [invalid_view]}),
        Id = expect_worker(Node, legacy, unknown),
        expect_finish(autoheal_worker, [{run_id, Id}, {result, crashed}, {reason, function_clause}]),
        ?assertEqual(Monitor, rpc:call(Node, erlang, whereis, [ekka_node_monitor]))
    after
        ekka_ct:stop_slave(Node),
        snabbkaffe:stop()
    end.

expect_worker(Node, Kind, Targets) ->
    Line = expect_event(autoheal_worker, [{phase, start}, {node, Node}, {kind, Kind}, {targets, Targets}]),
    {match, [Id]} = re:run(Line, "run_id=([0-9]+) ", [{capture, all_but_first, list}]),
    list_to_integer(Id).

expect_rpc(Id, Node, Attempt, Result, Reason) ->
    Fields = [{run_id, Id}, {target, Node}, {attempt, Attempt}],
    expect_event(autoheal_rpc, [{phase, start} | Fields]),
    Line = expect_finish(autoheal_rpc, [{result, Result}, {reason, Reason} | Fields]),
    case {Result, Reason} of
        {membership_confirmed, none} ->
            ?assert(lists:suffix("Membership recovery completed on " ++ atom_to_list(Node), Line));
        _ -> ok
    end.

expect_finish(Event, Fields) ->
    Line = expect_event(Event, [{phase, finish} | Fields]),
    ?assertMatch({match, _}, re:run(Line, "elapsed_ms=[0-9]+( |$)")),
    Line.

expect_event(Event, Fields) ->
    receive
        {autoheal_log, "event=" ++ _ = Format, Args} ->
            Line = lists:flatten(io_lib:format(Format, Args)),
            Words = string:tokens(Line, " "),
            lists:foreach(fun({Key, Value}) ->
                Field = lists:flatten(io_lib:format("~s=~0p", [Key, Value])),
                ?assert(lists:member(Field, Words), {Field, Line})
            end, [{event, Event} | Fields]),
            Line
    after 5000 -> ct:fail({missing_event, Event, Fields})
    end.

watch_recovery_logs(Node) ->
    watch_recovery_logs(Node, warning).

watch_recovery_logs(Node, Level) ->
    Test = self(),
    Filter = fun
        (#{msg := {"Ekka(Autoheal): " ++ Format, Args}}, _) ->
            Test ! {autoheal_log, Format, Args},
            ignore;
        (#{msg := {"Ekka(Monitor): " ++ Format, Args}}, _) ->
            Test ! {autoheal_log, Format, Args},
            ignore;
        (_, _) ->
            ignore
    end,
    ok = rpc:call(Node, logger, set_primary_config, [level, Level]),
    ok = rpc:call(Node, logger, add_primary_filter, [?MODULE, {Filter, undefined}]).

stopped_target_error() ->
    {error, {application_restart_failed, {listener_retry_failed, listener_busy}}}.

with_failed_target_cluster(Names, Check) ->
    Test = self(),
    View = fun(Node, Nodes) -> fun() -> {[Node], Nodes -- [Node]} end end,
    with_heal_cluster(Names, View, fun([_A, _B, C | _] = Nodes) ->
        mock_heal(C, Test, fun(_) ->
            Test ! {heal_started, node(), self()},
            receive {release, Result} -> Result end
        end),
        Check(Nodes)
    end).

fail_cluster_heal(A, C, Request, Targets, Reports, Result) ->
    ok = ekka_node_monitor:cast(A, Request),
    Worker = receive {heal_started, C, Pid} -> Pid after 5000 -> ct:fail(no_initial_heal) end,
    report_partitions(A, Reports),
    Worker ! {release, Result},
    expect_heal_calls(Targets).

await_peer_view(Timeout) ->
    receive
        {peer_view_requested, Pid} -> Pid;
        {heal_called, Node} -> ct:fail({heal_before_peer_view, Node})
    after Timeout -> ct:fail(no_peer_view_query)
    end.

t_idle_report_heals_after_complete_view(_Config) ->
    Test = self(),
    with_heal_cluster([ah_idle1, ah_idle2, ah_idle3], watched_complete_view(Test),
                      fun([Leader, Reporter, _] = Nodes) ->
                          lists:foreach(fun(Node) -> mock_heal(Node, Test, fun(_) -> ok end) end, Nodes),
                          report_partitions(Leader, [Reporter]),
                          expect_view_reads(Nodes),
                          expect_heals([Reporter])
                      end).

t_reported_heal_handoff_timeout(_Config) ->
    check_handoff_timeout([ah_dispatch1, ah_dispatch2, ah_dispatch3], 2).

t_last_step_handoff_timeout(_Config) ->
    check_handoff_timeout([ah_last1, ah_last2, ah_last3], 3).

check_handoff_timeout(Names, ReportCount) ->
    Test = self(),
    Setup = fun([_Leader, N2, N3]) ->
        install_handoff_mock(N2),
        install_timed_out_handoff(N3, Test)
    end,
    with_reported_heal(Names, watched_complete_view(Test), ReportCount, Setup,
                       fun([Leader, N2, N3] = Nodes) ->
                           expect_view_reads(Nodes),
                           case ReportCount of
                               2 -> expect_heal_calls([N3]);
                               3 -> expect_heal_calls([N3, N2, N3])
                           end,
                           receive
                               {handoff, N3, _, _} -> ok
                           after 5000 -> error(no_handoff_request)
                           end,
                           assert_no_heal_work(8500),
                           ?assert(ekka:is_running(Leader, ekka))
                       end).

t_unconfirmed_peer_heal_blocks_last_step(_Config) ->
    Test = self(),
    Setup = fun([Leader, N2, N3]) ->
        ok = watch_recovery_logs(Leader),
        install_handoff_mock(N3),
        ok = rpc:call(N2, meck, expect, [ekka_cluster, heal, fun(shutdown_and_reboot) ->
            notify_heal(Test),
            exit(unknown_heal_outcome)
        end])
    end,
    with_reported_heal([ah_peer1, ah_peer2, ah_peer3], fun complete_view/2, 3, Setup,
                       fun([Leader, N2, N3]) ->
                           expect_heal_calls([N3, N2]),
                           assert_no_heal_work(2500),
                           expect_finish(autoheal_rpc, [{target, N3}, {result, membership_confirmed}]),
                           expect_finish(autoheal_worker, [{kind, partition}, {result, done}]),
                           Id = expect_worker(Leader, handoff, [N2, N3]),
                           expect_rpc(Id, N2, 1, unconfirmed, unknown_heal_outcome),
                           expect_finish(autoheal_worker, [{run_id, Id}, {result, failed},
                                                          {reason, unknown_heal_outcome}]),
                           ?assert(ekka:is_running(N2, ekka)),
                           ?assert(ekka:is_running(Leader, ekka))
                       end).

assert_no_heal_work(Timeout) ->
    receive
        {heal_called, Node} -> ct:fail({unexpected_heal, Node});
        {handoff, Node, Targets, _} -> ct:fail({unexpected_handoff, Node, Targets});
        {cluster_view, Node} -> ct:fail({unexpected_replan, Node})
    after Timeout ->
        ok
    end.

watched_complete_view(Test) ->
    fun(_Node, Nodes) ->
        fun() ->
            Test ! {cluster_view, node()},
            {Nodes, []}
        end
    end.

expect_view_reads(Nodes) ->
    lists:foreach(fun(Node) ->
        receive {cluster_view, Node} -> ok
        after 5000 -> ct:fail({no_view_read, Node})
        end
    end, Nodes).

install_timed_out_handoff(Node, Test) ->
    ok = rpc:call(Node, meck, new, [ekka_autoheal, [passthrough, no_link]]),
    ok = rpc:call(Node, meck, expect, [ekka_autoheal, continue_heal,
        fun(Targets, Excluded, _Delay, _Attempts) ->
            Test ! {handoff, node(), Targets, Excluded},
            timer:sleep(15000),
            ok
        end]).

t_autoheal_asymm(_Config) ->
    [N1,N2,N3,N4] = Nodes = lists:map(fun start_slave_node/1, [ah1,ah2,ah3,ah4]),
    try
        %% Create cluster
        ok = rpc:call(N2, ekka, join, [N1]),
        ok = rpc:call(N3, ekka, join, [N1]),
        ok = rpc:call(N4, ekka, join, [N1]),
        ?check_trace(
            begin
                %% Simulate asymmetric netsplit
                true = rpc:cast(N2, net_kernel, disconnect, [N1]),
                true = rpc:cast(N3, net_kernel, disconnect, [N1]),
                true = rpc:cast(N4, net_kernel, disconnect, [N2]),
                ok = timer:sleep(1000),
                %% Asymmetric split, but it's enough to reboot N1 and N2
                NodesInfo = [running_nodes, stopped_nodes],
                [[N1,N4], [N2,N3]] = [rpc:call(N1, ekka, info, [I]) || I <- NodesInfo],
                [[N2,N3], [N1,N4]] = [rpc:call(N2, ekka, info, [I]) || I <- NodesInfo],
                [[N2,N3,N4], [N1]] = [rpc:call(N3, ekka, info, [I]) || I <- NodesInfo],
                [[N1,N3,N4], [N2]] = [rpc:call(N4, ekka, info, [I]) || I <- NodesInfo],
                %% Wait for autoheal
                ok = timer:sleep(12000),
                Nodes = rpc:call(N1, ekka, info, [running_nodes]),
                Nodes = rpc:call(N2, ekka, info, [running_nodes]),
                Nodes = rpc:call(N3, ekka, info, [running_nodes]),
                Nodes = rpc:call(N4, ekka, info, [running_nodes]),
                rpc:call(N1, ekka, leave, []),
                rpc:call(N2, ekka, leave, []),
                rpc:call(N3, ekka, leave, []),
                rpc:call(N4, ekka, leave, [])
            end,
            fun(Trace) ->
                ?assertMatch(
                    [#{need_reboot := [N1, N2, N3, N4]}],
                    ?of_kind("Healing cluster partition", Trace)
                )
            end
        )
    after
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes),
        snabbkaffe:stop()
    end.

t_autoheal_fullsplit(_Config) ->
    [N1,N2,N3,N4] = Nodes = lists:map(fun start_slave_node/1, [fs1,fs2,fs3,fs4]),
    try
        %% Create cluster
        ok = rpc:call(N2, ekka, join, [N1]),
        ok = rpc:call(N3, ekka, join, [N1]),
        ok = rpc:call(N4, ekka, join, [N1]),
        %% Join starts membership discovery asynchronously. Let every node learn
        %% the same member GUIDs before cutting the links used by ping/pong.
        Members = lists:sort([begin
            #member{guid = Guid} = rpc:call(N, ekka_membership, local_member, []),
            {N, Guid}
        end || N <- Nodes]),
        ok = wait_until(fun() ->
            lists:all(fun(N) ->
                View = rpc:call(N, ekka_membership, members, [up]),
                Members =:= lists:sort([{M#member.node, M#member.guid} || M <- View])
            end, Nodes)
        end, 200),
        ?check_trace(
            begin
                %% Disconnect every pair in the established cluster.
                true = rpc:cast(N1, net_kernel, disconnect, [N2]),
                true = rpc:cast(N1, net_kernel, disconnect, [N3]),
                true = rpc:cast(N1, net_kernel, disconnect, [N4]),
                true = rpc:cast(N2, net_kernel, disconnect, [N3]),
                true = rpc:cast(N2, net_kernel, disconnect, [N4]),
                true = rpc:cast(N3, net_kernel, disconnect, [N4]),
                ok = timer:sleep(1000),
                %% Full split, all nodes except one need to be rebooted
                NodesInfo = [running_nodes, stopped_nodes],
                [[N1], [N2,N3,N4]] = [rpc:call(N1, ekka, info, [I]) || I <- NodesInfo],
                [[N2], [N1,N3,N4]] = [rpc:call(N2, ekka, info, [I]) || I <- NodesInfo],
                [[N3], [N1,N2,N4]] = [rpc:call(N3, ekka, info, [I]) || I <- NodesInfo],
                [[N4], [N1,N2,N3]] = [rpc:call(N4, ekka, info, [I]) || I <- NodesInfo],
                ok = wait_until(fun() -> joined(Nodes) end, 240),
                rpc:call(N1, ekka, leave, []),
                rpc:call(N2, ekka, leave, []),
                rpc:call(N3, ekka, leave, []),
                rpc:call(N4, ekka, leave, [])
            end,
            fun(Trace) ->
                ?assertMatch(
                    [#{need_reboot := [N2, N3, N4]}],
                    ?of_kind("Healing cluster partition", Trace)
                )
            end
        )
    after
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes),
        snabbkaffe:stop()
    end.

t_join_before_partition_confirmation(_Config) ->
    join_during_split(conflicting).

t_join_with_matching_schemas(_Config) ->
    join_during_split(matching).

join_during_split(Schemas) ->
    [A, B, D, X] = Nodes = [start_slave_node(N) || N <- [merge_a, merge_b, merge_d, merge_x]],
    try
        ok = erpc:call(D, ekka, join, [A]),
        case Schemas of
            matching -> ok = erpc:call(B, ekka, join, [D]);
            conflicting -> ok
        end,
        ok = wait_until(fun() -> leader_agrees([A, D], A) end, 100),
        %% Only the conflicting case adds B to one side during the split.
        %% Keep the regular confirmation timer disarmed until X joins.
        [ok = erpc:call(N, application, set_env, [ekka, cluster_autoheal, false]) || N <- [A, B, D]],
        ok = erpc:call(A, fun() ->
            lists:foreach(fun(N) ->
                erlang:set_cookie(N, isolated),
                erlang:disconnect_node(N)
            end, [B, D])
        end),
        ok = wait_until(fun() -> erpc:call(A, ekka_mnesia, running_nodes, []) =:= [A] end, 100),
        case Schemas of
            conflicting -> ok = erpc:call(B, ekka, join, [D]);
            matching -> ok
        end,
        ok = erpc:call(A, fun() ->
            lists:foreach(fun(N) ->
                erlang:set_cookie(N, erlang:get_cookie()),
                pong = net_adm:ping(N)
            end, [B, D])
        end),
        ok = wait_until(fun() ->
            lists:member(D, erpc:call(A, ekka_node_monitor, partitions, [])) andalso
            erpc:call(D, ekka_node_monitor, partitions, []) =:= [A] andalso
            leader_agrees([A, D], A) andalso
            lists:all(fun(N) -> erpc:call(N, ekka_membership, is_converged, []) end, [A, D])
        end, 100),
        ExpectedDown = case Schemas of matching -> [B, D]; conflicting -> [D] end,
        ?assertEqual({[A], ExpectedDown}, erpc:call(A, ekka_mnesia, cluster_view, [])),
        ?assertEqual({[B, D], [A]}, erpc:call(D, ekka_mnesia, cluster_view, [])),
        [OldA, OldB, OldD] = Old = monitors([A, B, D]),
        ?assert(lists:all(fun is_pid/1, Old)),
        [ok = erpc:call(N, application, set_env, [ekka, cluster_autoheal, 2000]) || N <- [A, B, D]],
        ok = erpc:call(X, ekka, join, [D]),
        ok = wait_until(fun() -> joined(Nodes) end, 100),
        case Schemas of
            conflicting ->
                ok = wait_until(fun() ->
                    [NewA, NewD] = monitors([A, D]),
                    is_pid(NewA) andalso NewA =/= OldA andalso
                    is_pid(NewD) andalso NewD =/= OldD andalso joined(Nodes)
                end, 200),
                ?assertEqual([OldB], monitors([B]));
            matching ->
                timer:sleep(6000),
                ?assertEqual(Old, monitors([A, B, D])),
                ?assert(joined(Nodes))
        end
    after
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes),
        snabbkaffe:stop()
    end.

%%--------------------------------------------------------------------
%% A partition report must survive the leader's Ekka being temporarily down:
%% the reporter keeps re-confirming and addresses the leader elected by then.
%%--------------------------------------------------------------------

t_confirm_retry_after_leader_ekka_restart(_Config) ->
    run_leader_restart_scenario(false).

t_confirm_retry_suppressed_after_clear(_Config) ->
    run_leader_restart_scenario(true).

run_leader_restart_scenario(ClearBeforeRecovery) ->
    [L, P, R] = Nodes = lists:map(fun start_slave_node/1, [pcr_l, pcr_p, pcr_r]),
    try
        ok = rpc:call(P, ekka, join, [L]),
        ok = rpc:call(R, ekka, join, [L]),
        ok = wait_until(fun() -> leader_agrees(Nodes, L) end, 100),
        Test = self(),
        ok = watch_reports(P, Test),
        ok = watch_confirm_targets(R, Test),
        ok = watch_recovery_logs(R),
        %% R confirms the partition against L, which is still the leader.
        true = rpc:cast(R, erlang, send,
                        [ekka_node_monitor,
                         {mnesia_system_event, {inconsistent_database, undefined, P}}]),
        ok = wait_until(fun() -> rpc:call(R, ekka_node_monitor, partitions, []) =:= [P] end, 100),
        ok = rpc:call(L, application, stop, [ekka]),
        %% Wait for the first confirmation to observe L as unavailable.
        receive {leader_checked, R, L} -> ok after 5000 -> ct:fail(no_first_confirm) end,
        Line = expect_event(autoheal_report, [{node, R}, {leader, L}, {partitions, [P]},
                                              {result, waiting}, {reason, report_failed}]),
        Prefix = io_lib:format("Cannot report the partitions ~0p ({report_failed,~0p,{'EXIT',{noproc,", [[P], L]),
        ?assertNotEqual(nomatch, string:find(Line, lists:flatten(Prefix))),
        case ClearBeforeRecovery of
            true ->
                true = rpc:cast(R, erlang, send,
                                [ekka_node_monitor, {mnesia_system_event, {mnesia_up, P}}]),
                ok = wait_until(fun() -> rpc:call(R, ekka_node_monitor, partitions, []) =:= [] end, 100);
            false ->
                ok
        end,
        %% L restarts its Ekka and gets a new GUID, so P becomes the leader.
        ok = rpc:call(L, ekka, start, []),
        ok = wait_until(fun() -> leader_agrees(Nodes, P) end, 100),
        case ClearBeforeRecovery of
            true ->
                receive
                    {autoheal_msg, P, {report_partition, R, _}} ->
                        ct:fail(reported_after_partition_cleared)
                after 6000 -> ok
                end,
                receive {cluster_view, P} -> ct:fail(planned_after_partition_cleared)
                after 0 -> ok
                end;
            false ->
                receive
                    {autoheal_msg, P, {report_partition, R, _}} -> ok
                after 10000 -> ct:fail(no_report_to_new_leader)
                end,
                receive {cluster_view, P} -> ok after 5000 -> ct:fail(no_plan_after_report) end
        end
    after
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes)
    end.

%%--------------------------------------------------------------------
%% A1b: a report accepted by the leader must be re-confirmed after the
%% leader's Ekka restarts before its planner timer runs.
%%--------------------------------------------------------------------
t_report_survives_leader_restart_before_planner(_Config) ->
    [L, P, R] = Nodes = lists:map(fun start_slave_node/1, [rp_l, rp_p, rp_r]),
    try
        ok = rpc:call(P, ekka, join, [L]),
        ok = rpc:call(R, ekka, join, [L]),
        ok = wait_until(fun() -> leader_agrees(Nodes, L) end, 100),
        Test = self(),
        ok = watch_reports(L, Test),
        ok = watch_reports(P, Test),
        ok = install_planner_drop(L, 1),
        ok = mock_heal(R, Test, fun(_) -> ok end),
        ok = inject_partition(R, P),
        receive {autoheal_msg, L, {report_partition, R, _}} -> ok
        after 10000 -> ct:fail(no_report_before_restart)
        end,
        %% The leader restarts before its planner runs. The reporter still
        %% observes the partition and must keep confirming.
        ok = rpc:call(L, application, stop, [ekka]),
        ok = rpc:call(L, ekka, start, []),
        ok = wait_until(fun() -> leader_agrees(Nodes, P) end, 200),
        receive {cluster_view, P} -> ok after 20000 -> ct:fail(no_replan) end,
        expect_heals([R])
    after
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes),
        snabbkaffe:stop()
    end.

t_disabled_report_tracks_leader_change(_Config) ->
    with_heal_cluster([dis_a, dis_b, dis_c], fun complete_view/2, fun([A, B, C] = Nodes) ->
        ok = wait_until(fun() -> leader_agrees(Nodes, A) end, 100),
        ok = disable_autoheal(A),
        ok = disable_autoheal(B),
        ok = watch_recovery_logs(C),
        ok = rpc:call(C, meck, new, [ekka_membership, [passthrough, no_link]]),
        ok = inject_partition(C, B),
        Fields = [{node, C}, {partitions, [B]}, {result, waiting}, {reason, autoheal_disabled}],
        expect_event(autoheal_report, [{leader, A} | Fields]),
        ok = rpc:call(C, meck, expect, [ekka_membership, leader, 0, B]),
        expect_event(autoheal_report, [{leader, B} | Fields])
    end).

t_new_partition_event_for_same_peer(_Config) ->
    [Leader, Peer, Reporter] = Nodes = lists:map(fun start_slave_node/1, [ev_l, ev_p, ev_r]),
    try
        [ok = rpc:call(N, ekka, join, [Leader]) || N <- [Peer, Reporter]],
        ok = wait_until(fun() -> leader_agrees(Nodes, Leader) end, 100),
        Test = self(),
        ok = watch_reports(Leader, Test),
        ok = watch_recovery_logs(Reporter),
        %% Keep the peer in the reporter's partition list across both events.
        ok = mock_heal(Reporter, Test, fun(_) -> ok end),
        ok = inject_partition(Reporter, Peer),
        receive {cluster_view, Leader} -> ok after 10000 -> ct:fail(no_first_plan) end,
        Fields = [{node, Reporter}, {leader, Leader}, {partitions, [Peer]}, {result, accepted}],
        expect_event(autoheal_report, Fields),
        expect_heals([Reporter]),
        receive {autoheal_log, "event=autoheal_report " ++ _, _} -> ct:fail(repeated_confirmation)
        after 0 -> ok end,
        ok = inject_partition(Reporter, Peer),
        receive {cluster_view, Leader} -> ok after 10000 -> ct:fail(no_second_plan) end,
        expect_event(autoheal_report, Fields),
        expect_heals([Reporter])
    after
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes),
        snabbkaffe:stop()
    end.

%% A1b on a mixed cluster: when the target does not export the acknowledged
%% entry point, the sender falls back to the legacy report.
t_report_falls_back_to_legacy_protocol(_Config) ->
    [L, P, R] = Nodes = lists:map(fun start_slave_node/1, [rpl_l, rpl_p, rpl_r]),
    try
        ok = rpc:call(P, ekka, join, [L]),
        ok = rpc:call(R, ekka, join, [L]),
        ok = wait_until(fun() -> leader_agrees(Nodes, L) end, 100),
        Test = self(),
        ok = watch_reports(L, Test),
        ok = mock_heal(R, Test, fun(_) -> ok end),
        ok = install_legacy_report_fallback(L),
        ok = watch_recovery_logs(R),
        ok = inject_partition(R, P),
        receive {autoheal_msg, L, {report_partition, R}} -> ok
        after 10000 -> ct:fail(no_legacy_report)
        end,
        expect_event(autoheal_report, [{node, R}, {leader, L}, {partitions, [P]}, {result, sent}]),
        receive {cluster_view, L} -> ok after 15000 -> ct:fail(no_plan) end,
        receive {autoheal_msg, L, {report_partition, R}} -> ct:fail(repeated_legacy_cast)
        after 6500 -> ok end,
        expect_heals([R])
    after
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes),
        snabbkaffe:stop()
    end.

%% A2: a heal dispatched to a coordinator whose Ekka is down must be retried
%% and delivered with an acknowledgement once the coordinator is back.
t_planner_retries_dead_coordinator(_Config) ->
    Names = [ah_dead1, ah_dead2, ah_dead3],
    [A, B, C] = Nodes = lists:map(fun start_slave_node/1, Names),
    try
        [ok = rpc:call(N, ekka, join, [A]) || N <- [B, C]],
        ok = wait_until(fun() -> leader_agrees(Nodes, A) end, 100),
        Test = self(),
        ok = install_split_view(Nodes, B),
        ok = mock_heal(A, Test, fun(_) -> ok end),
        ok = mock_heal(C, Test, fun(_) -> ok end),
        %% B's mnesia stays up, but its Ekka (and node monitor) is gone.
        ok = rpc:call(B, application, stop, [ekka]),
        ok = inject_partition(C, A),
        assert_no_heal_work(6500),
        ok = rpc:call(B, ekka, start, []),
        expect_heals([A, C])
    after
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes),
        snabbkaffe:stop()
    end.

t_unconfirmed_dispatch_waits_for_new_event(_Config) ->
    check_concurrent_report([un_a, un_b, un_c], unknown).

t_confirmed_dispatch_rechecks_new_report(_Config) ->
    check_concurrent_report([re_a, re_b, re_c], confirmed).

check_concurrent_report(Names, Outcome) ->
    [A, B, C] = Nodes = lists:map(fun start_slave_node/1, Names),
    try
        [ok = rpc:call(N, ekka, join, [A]) || N <- [B, C]],
        ok = wait_until(fun() -> leader_agrees(Nodes, A) end, 100),
        ok = install_split_view(Nodes, B),
        Test = self(),
        ok = watch_recovery_logs(A, case Outcome of confirmed -> warning; unknown -> critical end),
        ok = rpc:call(B, meck, new, [ekka_node_monitor, [passthrough, no_link]]),
        ok = rpc:call(B, meck, expect, [ekka_node_monitor, dispatch_heal,
            fun(_, _, Ref) ->
                Test ! {dispatched, self()},
                receive
                    confirmed -> {ok, Ref};
                    unknown -> {badrpc, nodedown}
                after 9000 -> error(no_reply)
                end
            end]),
        Event = make_ref(),
        {ok, _} = rpc:call(A, ekka_node_monitor, report_partition, [C, Event]),
        Worker = receive {dispatched, Pid} -> Pid after 6000 -> ct:fail(no_dispatch) end,
        Other = make_ref(),
        {ok, _} = rpc:call(A, ekka_node_monitor, report_partition, [A, Other]),
        case Outcome of
            confirmed ->
                [ok = rpc:call(N, meck, expect, [ekka_mnesia, cluster_view,
                     fun() -> Test ! {cluster_view, node()}, {Nodes, []} end]) || N <- Nodes],
                Worker ! confirmed,
                expect_view_reads(Nodes),
                expect_event(autoheal_dispatch, [{node, A}, {to, B}, {result, accepted}]),
                expect_event(autoheal_dispatch, [{node, A}, {kind, recheck}, {targets, []},
                                                 {result, no_targets}, {reason, complete_view}]);
            unknown ->
                Worker ! unknown,
                Line = expect_event(autoheal_dispatch, [{node, A}, {to, B}, {result, unconfirmed}]),
                ?assertNotEqual(nomatch, string:find(Line, "Unconfirmed heal")),
                {ok, _} = rpc:call(A, ekka_node_monitor, report_partition, [A, Other]),
                {ok, _} = rpc:call(A, ekka_node_monitor, report_partition, [C, Event])
        end,
        receive {dispatched, _} -> ct:fail(repeated_dispatch) after 4500 -> ok end
    after
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes),
        snabbkaffe:stop()
    end.

%% A3: a busy target explicitly refuses the handoff instead of acknowledging
%% a request that it cannot safely start.
t_busy_handoff_is_rejected(_Config) ->
    [N1, N2, N3] = Nodes = lists:map(fun start_slave_node/1, [hq1, hq2, hq3]),
    try
        ok = rpc:call(N2, ekka, join, [N1]),
        ok = rpc:call(N3, ekka, join, [N1]),
        Test = self(),
        ok = mock_blocking_heal(N2, Test),
        ok = mock_heal(N1, Test, fun(_) -> ok end),
        ok = ekka_node_monitor:cast(N3, {heal_cluster, [N2], []}),
        Worker = receive {heal_started, N2, Pid} -> Pid
                 after 5000 -> ct:fail(no_initial_heal)
                 end,
        receive {heal_called, N2} -> ok after 0 -> ct:fail(no_initial_heal_call) end,
        ?assertEqual({error, busy},
                     rpc:call(N3, ekka_autoheal, continue_heal, [[N1], [], 100, 3], 5000)),
        receive {heal_called, N1} -> ct:fail(handoff_started_before_worker_exit)
        after 500 -> ok
        end,
        Worker ! release,
        receive {heal_called, N1} -> ct:fail(stale_handoff_started)
        after 3000 -> ok
        end,
        expect_heals([])
    after
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes),
        snabbkaffe:stop()
    end.

%% A4: a failed forward keeps the reports and retries them instead of
%% clearing them. The receiver only acknowledges after recording them.
t_forward_failure_keeps_retained_reports(_Config) ->
    [L, B, C] = Nodes = lists:map(fun start_slave_node/1, [fw_l, fw_b, fw_c]),
    try
        ok = rpc:call(B, ekka, join, [L]),
        ok = rpc:call(C, ekka, join, [L]),
        ok = wait_until(fun() -> leader_agrees(Nodes, L) end, 100),
        Test = self(),
        ok = watch_reports(L, Test),
        ok = mock_heal(C, Test, fun(_) -> ok end),
        ok = disable_autoheal(C),
        ok = inject_partition(C, B),
        ok = watch_recovery_logs(B),
        Replies = [{error, unavailable}, {error, unavailable}, meck:passthrough()],
        ok = rpc:call(L, meck, expect, [ekka_autoheal, accept_retained_reports, 2, meck:seq(Replies)]),
        %% A peer delivered the report to B, which is not the leader.
        ok = rpc:call(B, ekka_autoheal, accept_retained_reports, [[C]]),
        receive {autoheal_msg, L, {retained_reports, [C], _}} -> ok
        after 15000 -> ct:fail(forward_not_retried)
        end,
        Fields = [{node, B}, {leader, L}, {reporters, [C]}],
        expect_event(autoheal_report, [{result, waiting}, {reason, unavailable} | Fields]),
        expect_event(autoheal_report, [{result, accepted} | Fields]),
        expect_heal_called(C, 15000),
        expect_heals([]),
        assert_dispatch_logs_cleared(B)
    after
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes),
        snabbkaffe:stop()
    end.

t_late_forward_completion_keeps_new_wait(_Config) ->
    State = ekka_autoheal:init(),
    Key = {ekka_autoheal, dispatch_wait},
    Reason = {node(), [node()], unavailable},
    put(Key, {Reason, 2}),
    State = ekka_autoheal:handle_msg({forward_done, {Reason, 1}}, State),
    ?assertEqual({Reason, 2}, erase(Key)).

t_unconfirmed_forward_is_not_replayed(_Config) ->
    Test = self(),
    with_heal_cluster([fw_down1, fw_down2, fw_down3], watched_complete_view(Test),
        fun([Leader, Sender, Reporter]) ->
            ok = install_planner_drop(Leader, 1),
            ok = mock_heal(Reporter, Test, fun(_) -> ok end),
            ok = rpc:call(Leader, meck, new, [ekka_autoheal, [passthrough, no_link]]),
            ok = rpc:call(Leader, meck, expect, [ekka_autoheal, accept_retained_reports,
                fun(Reports, Receipt) ->
                    Result = meck:passthrough([Reports, Receipt]),
                    Test ! {accepted, Result},
                    Result
                end]),
            ok = watch_recovery_logs(Sender),
            ok = rpc:call(Sender, meck, new, [ekka_membership, [passthrough, no_link]]),
            ok = rpc:call(Sender, meck, expect, [ekka_membership, is_converged, 0, false]),
            ok = rpc:call(Sender, ekka_autoheal, accept_retained_reports, [[Reporter]]),
            expect_event(autoheal_dispatch, [{result, waiting}, {reason, leader_unknown}]),
            ok = rpc:call(Sender, meck, unload, [ekka_membership]),
            receive {accepted, {ok, _}} -> ok after 10000 -> ct:fail(no_acceptance) end,
            expect_event(autoheal_report, [{leader, Leader}, {reporters, [Reporter]}, {result, accepted}]),
            assert_dispatch_logs_cleared(Sender),
            ok = rpc:call(Leader, application, stop, [ekka]),
            ok = rpc:call(Leader, ekka, start, []),
            receive
                {accepted, _} -> ct:fail(replayed_forward);
                {heal_called, N} -> ct:fail({unexpected_heal, N})
            after 6500 -> ok
            end
        end).

t_busy_leader_rechecks_empty_forward(_Config) ->
    Test = self(),
    with_heal_cluster([fw_busy1, fw_busy2, fw_busy3], watched_complete_view(Test),
        fun([Leader, _, Target] = Nodes) ->
            ok = mock_blocking_heal(Target, Test),
            ok = rpc:call(Leader, ekka_autoheal, continue_heal, [[Target], [], 100, 1]),
            receive {heal_started, Target, Worker} ->
                receive {heal_called, Target} -> ok end,
                ok = rpc:call(Leader, ekka_autoheal, accept_retained_reports, [[]]),
                Worker ! release
            after 5000 -> ct:fail(no_worker) end,
            expect_view_reads(Nodes),
            expect_heals([])
        end).

t_planner_resumes_after_enable(_Config) ->
    Test = self(),
    with_heal_cluster([en_a, en_b, en_c], watched_complete_view(Test),
        fun([Leader, Peer, _] = Nodes) ->
            ok = wait_until(fun() -> leader_agrees(Nodes, Leader) end, 100),
            {ok, _} = rpc:call(Leader, ekka_node_monitor, report_partition, [Peer, make_ref()]),
            ok = disable_autoheal(Leader),
            receive {cluster_view, _} -> ct:fail(planned_while_disabled) after 3500 -> ok end,
            ok = rpc:call(Leader, application, set_env, [ekka, cluster_autoheal, 2000]),
            expect_view_reads(Nodes)
        end).

%% A6: a partial view cannot be used to recompute a split; retry instead of
%% restarting the healthy leader.
t_partial_view_does_not_restart_healthy_node(_Config) ->
    Names = [ah_partial1, ah_partial2, ah_partial3],
    [A, B, C] = Nodes = lists:map(fun start_slave_node/1, Names),
    try
        [ok = rpc:call(N, ekka, join, [A]) || N <- [B, C]],
        ok = wait_until(fun() -> leader_agrees(Nodes, A) end, 100),
        Test = self(),
        ok = mock_heal(A, Test, fun(_) -> ok end),
        ok = mock_heal(C, Test, fun(_) -> ok end),
        ok = install_partial_view(Nodes, C, [A]),
        ok = watch_recovery_logs(A, warning),
        report_partitions(A, [C]),
        expect_blocked_log(15000),
        assert_no_heal_work(3000),
        ?assert(ekka:is_running(A, ekka))
    after
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes),
        snabbkaffe:stop()
    end.

%% A7 (confirmed behavior): with the oldest member down, reports keep retrying
%% the configured leader instead of electing a live fallback.
t_dead_leader_keeps_retrying(_Config) ->
    [L, B, C] = Nodes = lists:map(fun start_slave_node/1, [dl_l, dl_b, dl_c]),
    try
        ok = rpc:call(B, ekka, join, [L]),
        ok = rpc:call(C, ekka, join, [L]),
        ok = wait_until(fun() -> leader_agrees(Nodes, L) end, 100),
        Test = self(),
        ok = mock_heal(B, Test, fun(_) -> ok end),
        ok = mock_heal(C, Test, fun(_) -> ok end),
        ok = watch_recovery_logs(C, warning),
        ok = slave:stop(L),
        ok = inject_partition(C, B),
        expect_report_retry_log(L, 15000),
        assert_no_heal_work(3000)
    after
        lists:foreach(fun ekka_ct:stop_slave/1, [B, C]),
        snabbkaffe:stop()
    end.

%% A8: an unreachable schema member blocks planning, but the planner reports
%% the block (rate-limited) instead of retrying silently.
t_planner_logs_when_schema_node_down(_Config) ->
    [A, B, C, D] = Nodes = lists:map(fun start_slave_node/1, [dn_a, dn_b, dn_c, dn_d]),
    try
        [ok = rpc:call(N, ekka, join, [A]) || N <- [B, C, D]],
        ok = wait_until(fun() -> leader_agrees(Nodes, A) end, 100),
        Test = self(),
        [ok = mock_heal(N, Test, fun(_) -> ok end) || N <- [A, B, C]],
        ok = watch_recovery_logs(A, warning),
        ok = slave:stop(D),
        ok = wait_until(fun() -> not lists:member(D, connected_nodes(A)) end, 100),
        ok = inject_partition(C, B),
        expect_blocked_log(D, 15000),
        assert_no_heal_work(3000)
    after
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes),
        snabbkaffe:stop()
    end.

leader_agrees(Nodes, Leader) ->
    lists:all(fun(N) -> rpc:call(N, ekka_membership, leader, []) =:= Leader end, Nodes).

watch_reports(Node, Test) ->
    ok = rpc:call(Node, meck, new, [ekka_autoheal, [passthrough, no_link]]),
    ok = rpc:call(Node, meck, expect, [ekka_autoheal, handle_msg,
        fun(Msg, Autoheal) ->
            Test ! {autoheal_msg, node(), Msg},
            meck:passthrough([Msg, Autoheal])
        end]),
    ok = rpc:call(Node, meck, new, [ekka_mnesia, [passthrough, no_link]]),
    ok = rpc:call(Node, meck, expect, [ekka_mnesia, cluster_view,
        fun() ->
            Test ! {cluster_view, node()},
            meck:passthrough([])
        end]).

watch_confirm_targets(Node, Test) ->
    ok = rpc:call(Node, meck, new, [ekka_membership, [passthrough, no_link]]),
    ok = rpc:call(Node, meck, expect, [ekka_membership, leader,
        fun() ->
            Leader = meck:passthrough([]),
            Test ! {leader_checked, node(), Leader},
            Leader
        end]).

inject_partition(Node, Peer) ->
    true = rpc:cast(Node, erlang, send,
                    [ekka_node_monitor,
                     {mnesia_system_event, {inconsistent_database, undefined, Peer}}]),
    wait_until(fun() -> rpc:call(Node, ekka_node_monitor, partitions, []) =:= [Peer] end, 100).

connected_nodes(Node) ->
    rpc:call(Node, erlang, nodes, []).

install_planner_drop(Node, Count) ->
    Key = {?MODULE, planner_drops},
    ok = rpc:call(Node, application, set_env, [ekka, Key, Count]),
    ok = rpc:call(Node, meck, new, [ekka_node_monitor, [passthrough, no_link]]),
    ok = rpc:call(Node, meck, expect, [ekka_node_monitor, run_after,
        fun(Delay, Msg = {autoheal, {create_splitview, _}}) ->
            case application:get_env(ekka, Key, 0) of
                N when N > 0 ->
                    ok = application:set_env(ekka, Key, N - 1),
                    erlang:send_after(60000, self(), {?MODULE, dropped_planner});
                _ ->
                    meck:passthrough([Delay, Msg])
            end;
           (Delay, Msg) ->
            meck:passthrough([Delay, Msg])
        end]).

install_legacy_report_fallback(Node) ->
    ok = rpc:call(Node, meck, new, [ekka_node_monitor, [passthrough, no_link]]),
    ok = rpc:call(Node, meck, expect, [ekka_node_monitor, report_partition,
        fun(Reporter, EventRef) ->
            erlang:raise(error, undef, [{ekka_node_monitor, report_partition, [Reporter, EventRef], []}])
        end]).

install_split_view(Nodes, SplitNode) ->
    install_view(Nodes, fun(Node, All) ->
        case Node of
            SplitNode -> fun() -> {[Node], All -- [Node]} end;
            _ -> fun() -> {All, []} end
        end
    end).

install_partial_view(Nodes, PartialNode, Visible) ->
    install_view(Nodes, fun(Node, All) ->
        case Node of
            PartialNode -> fun() -> {[Node], Visible} end;
            _ -> fun() -> {All, []} end
        end
    end).

disable_autoheal(Node) ->
    rpc:call(Node, application, set_env, [ekka, cluster_autoheal, false]).

expect_heal_called(Node, Timeout) ->
    receive
        {heal_called, Node} -> ok;
        {heal_called, Other} -> ct:fail({unexpected_heal, Other})
    after Timeout ->
        ct:fail({heal_not_dispatched, Node})
    end.

expect_blocked_log(Timeout) ->
    expect_log_prefix("Autoheal planner is blocked", Timeout).

expect_blocked_log(MissingNode, Timeout) ->
    expect_log_args("Autoheal planner is blocked",
                    fun([{members_unreachable, Missing}]) ->
                            lists:member(MissingNode, Missing);
                       (_) -> false
                    end, Timeout).

expect_log_args(Prefix, Pred, Timeout) ->
    receive
        {autoheal_log, Format, Args} ->
            case lists:prefix(Prefix, Format) andalso Pred(Args) of
                true -> ok;
                false -> expect_log_args(Prefix, Pred, Timeout)
            end
    after Timeout ->
        ct:fail({log_not_seen, Prefix})
    end.

expect_report_retry_log(Leader, Timeout) ->
    expect_log_args("event=autoheal_report ",
                    fun([_, Target, _, report_failed | _]) -> Target =:= Leader;
                       (_) -> false
                    end, Timeout).

expect_log_prefix(Prefix, Timeout) ->
    receive
        {autoheal_log, Format, _} ->
            case lists:prefix(Prefix, Format) of
                true -> ok;
                false -> expect_log_prefix(Prefix, Timeout)
            end
    after Timeout ->
        ct:fail({log_not_seen, Prefix})
    end.

start_slave_node(Name) ->
    Node = ekka_ct:start_slave(node, Name),
    ok = init_app_envs(Node),
    ok = rpc:call(Node, ekka, start, []),
    ok = ekka_ct:wait_running(Node),
    true = ekka:is_running(Node, ekka),
    Node.

init_app_envs(N) ->
    _ = rpc:call(N, application, load, [ekka]),
    Config = [{ekka, [{cluster_name, ekka},
                      {cluster_enable, true},
                      {cluster_autoheal, 2000},
                      {cluster_discovery, {manual, []}}
                     ]
              }],
    rpc:call(N, application, set_env, [Config]).

%%--------------------------------------------------------------------
%% heal_node/1 single-rpc unit tests
%%--------------------------------------------------------------------

%% Verifies that ekka_autoheal:heal_node/1 invokes ekka_cluster:heal/1 with
%% the single atom shutdown_and_reboot (single-rpc path) and does not crash.
%% The slave runs the real ekka_cluster, so the clause must exist and return ok.
t_heal_single_rpc(_Config) ->
    Node = start_slave_node(sr1),
    try
        %% Direct rpc validates the clause exists and returns ok.
        %% heal(shutdown_and_reboot) on a standalone slave:
        %%   prepare(heal) -> announce + application:stop(ekka)
        %%   reboot()      -> ekka:start()
        %% The slave ends up running ekka again.
        ok = rpc:call(Node, ekka_cluster, heal, [shutdown_and_reboot], 30000),
        ok = ekka_ct:wait_running(Node),
        true = ekka:is_running(Node, ekka),
        %% Invoke heal_node/1 proper and verify it completes without crash.
        %% Return value is not contractual; we only care that it doesn't raise.
        _ = ekka_autoheal:heal_node(Node),
        ok = ekka_ct:wait_running(Node),
        true = ekka:is_running(Node, ekka)
    after
        ekka_ct:stop_slave(Node)
    end.

%% Verifies that a 2-node cluster is fully re-joined at mnesia level after
%% one peer executes heal(shutdown_and_reboot). This is a regression guard:
%% an earlier draft of heal/1 that omitted ekka_mnesia:ensure_stopped/started
%% left both nodes alive with only self in running_nodes (i.e. mnesia schema
%% never re-joined the cluster).
t_heal_restores_mnesia_running_nodes(_Config) ->
    [N1, N2] = Nodes = lists:map(fun start_slave_node/1, [mr1, mr2]),
    try
        %% Form a 2-node cluster.
        ok = rpc:call(N2, ekka, join, [N1]),
        true = lists:sort(rpc:call(N1, ekka_mnesia, running_nodes, [])) =:=
               lists:sort(Nodes),
        true = lists:sort(rpc:call(N2, ekka_mnesia, running_nodes, [])) =:=
               lists:sort(Nodes),
        %% Have N2 perform the atomic heal locally.
        %% Success contract: after this call, mnesia schema on N2 has
        %% re-joined the cluster (not running as a detached singleton).
        ok = rpc:call(N2, ekka_cluster, heal, [shutdown_and_reboot], 30000),
        ok = ekka_ct:wait_running(N2),
        true = ekka:is_running(N2, ekka),
        %% Both nodes must see each other in mnesia running_nodes again.
        ?assertEqual(lists:sort(Nodes),
                     lists:sort(rpc:call(N1, ekka_mnesia, running_nodes, []))),
        ?assertEqual(lists:sort(Nodes),
                     lists:sort(rpc:call(N2, ekka_mnesia, running_nodes, [])))
    after
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes)
    end.

%% Integration test: full autoheal GenServer path on a 2-node cluster
%% ends with mnesia cluster fully re-joined on BOTH nodes.
%%
%% This is the end-to-end guard for the regression where an earlier draft
%% of heal(shutdown_and_reboot) skipped the ekka_mnesia stop/start pair
%% and left the victim's mnesia schema as a detached singleton after the
%% autoheal completed (ekka layer looked healthy, but
%% ekka_mnesia:running_nodes/0 returned just self on each node).
%%
%% Trigger is net_kernel:disconnect (not a direct ekka_cluster:heal/1 call),
%% so the autoheal GenServer drives the whole chain:
%%   partition detected -> split view computed -> coordinator picks victim
%%   -> rpc to victim's ekka_cluster:heal(shutdown_and_reboot)
%%   -> victim runs prepare(heal), ensure_stopped, ensure_started, reboot
%%   -> mnesia schema re-joins the cluster peer
%%
%% Failure mode if regression returns: ekka running_nodes eventually shows
%% both, but ekka_mnesia:running_nodes/0 stays at [self()] on each side.
t_autoheal_restores_mnesia(_Config) ->
    [N1, N2] = Nodes = lists:map(fun start_slave_node/1, [ahm1, ahm2]),
    try
        %% Form a 2-node cluster and sanity-check both layers are in sync.
        ok = rpc:call(N2, ekka, join, [N1]),
        ?assertEqual(lists:sort(Nodes),
                     lists:sort(rpc:call(N1, ekka_mnesia, running_nodes, []))),
        ?assertEqual(lists:sort(Nodes),
                     lists:sort(rpc:call(N2, ekka_mnesia, running_nodes, []))),
        ?check_trace(
            begin
                %% Symmetric 2-node netsplit. Autoheal picks a coordinator
                %% deterministically (the node with the lexicographically
                %% smaller running-nodes list) and rpcs heal into the peer.
                true = rpc:cast(N1, net_kernel, disconnect, [N2]),
                ok = timer:sleep(1000),
                %% Each side now sees only itself.
                [N1] = rpc:call(N1, ekka, info, [running_nodes]),
                [N2] = rpc:call(N1, ekka, info, [stopped_nodes]),
                [N2] = rpc:call(N2, ekka, info, [running_nodes]),
                [N1] = rpc:call(N2, ekka, info, [stopped_nodes]),
                %% Wait for the autoheal GenServer to drive the full chain.
                ok = timer:sleep(12000),
                %% Ekka membership view recovered on both nodes.
                ?assertEqual(lists:sort(Nodes),
                             lists:sort(rpc:call(N1, ekka, info, [running_nodes]))),
                ?assertEqual(lists:sort(Nodes),
                             lists:sort(rpc:call(N2, ekka, info, [running_nodes]))),
                %% Mnesia cluster view also recovered on both nodes.
                %% This is the specific assertion that would fail if the
                %% ensure_stopped/started pair were missing from
                %% heal(shutdown_and_reboot).
                ?assertEqual(lists:sort(Nodes),
                             lists:sort(rpc:call(N1, ekka_mnesia, running_nodes, []))),
                ?assertEqual(lists:sort(Nodes),
                             lists:sort(rpc:call(N2, ekka_mnesia, running_nodes, [])))
            end,
            fun(Trace) ->
                ?assertMatch(
                    [#{need_reboot := [_]} | _],
                    ?of_kind("Healing cluster partition", Trace)
                )
            end
        )
    after
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes),
        snabbkaffe:stop()
    end.

%% Verifies that heal_node/1 uses a 30s timeout (not infinity) on every rpc:call.
%% A live-timeout test would burn 30s of CI wall-clock, so we inspect the
%% source to ensure the bounded timeout is present and infinity is absent
%% within the heal_node/1 function body.
t_heal_timeout_30s(_Config) ->
    SrcPath = locate_ekka_autoheal_src(),
    {ok, Bin} = file:read_file(SrcPath),
    Src = binary_to_list(Bin),
    FunText = extract_heal_node_body(Src),
    %% Must contain bounded 30s timeout on rpc:call.
    ?assertNotEqual(nomatch, string:find(FunText, ", 30000)")),
    %% Must NOT use infinity timeout anywhere in heal_node/1.
    ?assertEqual(nomatch, string:find(FunText, "infinity")),
    ok.

locate_ekka_autoheal_src() ->
    {ok, Cwd} = file:get_cwd(),
    Candidates0 = [
        filename:join([Cwd, "src", "ekka_autoheal.erl"]),
        filename:join([Cwd, "..", "src", "ekka_autoheal.erl"]),
        filename:join([Cwd, "..", "..", "src", "ekka_autoheal.erl"]),
        filename:join([Cwd, "..", "..", "..", "src", "ekka_autoheal.erl"]),
        filename:join([Cwd, "..", "..", "..", "..", "src", "ekka_autoheal.erl"])
    ],
    Candidates = case code:lib_dir(ekka) of
                     {error, _} -> Candidates0;
                     LibDir     -> Candidates0 ++
                                   [filename:join([LibDir, "src",
                                                   "ekka_autoheal.erl"])]
                 end,
    case [P || P <- Candidates, filelib:is_regular(P)] of
        [Found | _] -> Found;
        []          -> error({ekka_autoheal_src_not_found, Candidates})
    end.

extract_heal_node_body(Src) ->
    Marker = "heal_node(Node) ->",
    case string:find(Src, Marker) of
        nomatch ->
            error(heal_node_marker_not_found);
        Tail ->
            %% Stop at the next top-level form: a blank line followed by a
            %% non-whitespace character (start of another function or clause
            %% group). "\n\n" is the boundary used throughout this module.
            case string:find(Tail, "\n\n") of
                nomatch -> Tail;
                Rest    ->
                    Len = string:length(Tail) - string:length(Rest),
                    string:slice(Tail, 0, Len)
            end
    end.

t_heal_does_not_fallback_on_internal_function_clause(_Config) ->
    Node = start_slave_node(heal_internal_clause),
    try
        Test = self(),
        Prepare = fun(Action) ->
            Test ! {preparing, node()},
            prepare_join_only(Action)
        end,
        ok = rpc:call(Node, ekka, callback, [prepare, Prepare]),
        ok = ekka_node_monitor:cast(node(), {heal_cluster, [Node], []}),
        receive {preparing, Node} -> ok after 5000 -> error(heal_not_started) end,
        receive {preparing, Node} -> error(heal_replayed) after 3000 -> ok end,
        ?assert(ekka:is_running(Node, ekka))
    after
        ekka_ct:stop_slave(Node)
    end.

prepare_join_only(join) -> ok.

%% Poll Fun/0 until it returns true or Retries attempts have elapsed.
%% Sleep 50ms between attempts. Returns ok on success, errors on timeout.
wait_until(_Fun, 0) ->
    error({wait_until, timeout});
wait_until(Fun, Retries) when Retries > 0 ->
    case Fun() of
        true  -> ok;
        _     -> timer:sleep(50), wait_until(Fun, Retries - 1)
    end.

%%--------------------------------------------------------------------
%% A heal refused by the membership guard must be re-confirmed and retried; the retries
%% are bounded.
%%--------------------------------------------------------------------

t_autoheal_retries_rejected_heal(_Config) ->
    [N1, N2] = Nodes = lists:map(fun start_slave_node/1, [ah_retry1, ah_retry2]),
    try
        ok = rpc:call(N2, ekka, join, [N1]),
        ?assertEqual(lists:sort(Nodes), lists:sort(rpc:call(N1, ekka_mnesia, running_nodes, []))),
        [ok = install_test_guard(N, first_rejected) || N <- Nodes],
        true = rpc:cast(N1, net_kernel, disconnect, [N2]),
        ?assertEqual(ok, wait_until(fun() -> split_observed(Nodes) end, 100)),
        %% No second partition event is created: the retry must come from the rejected heal.
        ?assertEqual(ok, wait_until(fun() -> joined(Nodes) end, 400)),
        %% One rejected admission, one successful admission and the application start.
        ok = wait_until(fun() -> lists:sort([guard_calls(N) || N <- Nodes]) =:= [0, 3] end, 100)
    after
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes),
        snabbkaffe:stop()
    end.

t_autoheal_retry_is_bounded(_Config) ->
    [N1, N2] = Nodes = lists:map(fun start_slave_node/1, [ah_bound1, ah_bound2]),
    try
        ok = rpc:call(N2, ekka, join, [N1]),
        [ok = install_test_guard(N, always_rejected) || N <- Nodes],
        true = rpc:cast(N1, net_kernel, disconnect, [N2]),
        ?assertEqual(ok, wait_until(fun() -> lists:max([guard_calls(N) || N <- Nodes]) >= 3 end, 400)),
        ok = timer:sleep(3000),
        %% The heal is given up after the bounded attempts; no further attempts are made.
        ?assertEqual([0, 3], lists:sort([guard_calls(N) || N <- Nodes])),
        ?assertNotEqual(Nodes, rpc:call(N1, ekka_mnesia, running_nodes, []))
    after
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes),
        snabbkaffe:stop()
    end.

t_invalid_initial_view_is_retried(_Config) ->
    Invalid = fun(Attempt) -> Attempt =:= 1 end,
    with_view_failure([ah_initial1, ah_initial2], Invalid, fun(Nodes, Faulty) ->
        Monitors = monitors(Nodes),
        report_split(Nodes),
        wait_for_invalid_view(Faulty, 1),
        ?assertEqual(Monitors, monitors(Nodes)),
        ?assertEqual([0, 0], [guard_calls(N) || N <- Nodes]),
        ?assertEqual(ok, wait_until(fun() -> joined(Nodes) end, 400))
    end).

t_invalid_retry_view_is_retried(_Config) ->
    Invalid = fun(Attempt) -> Attempt =:= 2 end,
    with_view_failure([ah_retry_view1, ah_retry_view2], Invalid, fun(Nodes, Faulty) ->
        report_split(Nodes),
        wait_for_invalid_view(Faulty, 2),
        ?assertEqual([0, 1], lists:sort([guard_calls(N) || N <- Nodes])),
        ?assertEqual(ok, wait_until(fun() -> joined(Nodes) end, 400))
    end).

t_invalid_retry_views_exhaust_budget(_Config) ->
    Invalid = fun(Attempt) -> Attempt >= 2 end,
    with_view_failure([ah_invalid1, ah_invalid2], Invalid, fun(Nodes, Faulty) ->
        Monitors = monitors(Nodes),
        report_split(Nodes),
        wait_for_invalid_view(Faulty, 2),
        wait_for_invalid_view(Faulty, 3),
        receive {invalid_view, Faulty, Attempt} -> error({unexpected_view_read, Attempt})
        after 3000 -> ok
        end,
        ?assertEqual([0, 1], lists:sort([guard_calls(N) || N <- Nodes])),
        ?assertEqual(Monitors, monitors(Nodes)),
        ?assert(split_observed(Nodes))
    end).

with_view_failure(Names, Reject, Test) ->
    [N1, N2] = Nodes = lists:map(fun start_slave_node/1, Names),
    try
        ok = rpc:call(N2, ekka, join, [N1]),
        [ok = install_test_guard(N, first_rejected) || N <- Nodes],
        ok = rpc:call(N2, meck, new, [ekka_mnesia, [passthrough, no_link]]),
        Parent = self(),
        View = fun() ->
            Key = {?MODULE, view_reads},
            Attempt = application:get_env(ekka, Key, 0) + 1,
            ok = application:set_env(ekka, Key, Attempt),
            case Reject(Attempt) of
                true ->
                    Parent ! {invalid_view, node(), Attempt},
                    erlang:error(injected_view_failure);
                false ->
                    meck:passthrough([])
            end
        end,
        ok = rpc:call(N2, meck, expect, [ekka_mnesia, cluster_view, View]),
        Test(Nodes, N2)
    after
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes),
        snabbkaffe:stop()
    end.

report_split([N1, N2] = Nodes) ->
    %% Drive just one heal cycle. Let any partition confirmation timers from join
    %% elapse before setting up the split.
    [ok = rpc:call(N, application, set_env, [ekka, cluster_autoheal, false]) || N <- Nodes],
    ok = timer:sleep(3100),
    Leader = rpc:call(N1, ekka_membership, leader, []),
    true = rpc:cast(N1, net_kernel, disconnect, [N2]),
    ok = wait_until(fun() -> split_observed(Nodes) end, 100),
    ?assertEqual(pong, rpc:call(N1, net_adm, ping, [N2])),
    [ok = rpc:call(N, application, set_env, [ekka, cluster_autoheal, 2000]) || N <- Nodes],
    ok = ekka_node_monitor:cast(Leader, {report_partition, N2}).

monitors(Nodes) ->
    [rpc:call(N, erlang, whereis, [ekka_node_monitor]) || N <- Nodes].

wait_for_invalid_view(Node, Attempt) ->
    receive {invalid_view, Node, Attempt} -> ok
    after 15000 -> error({no_invalid_view, Attempt})
    end.

%% A heal whose membership change already started reports an error; it must not be
%% replayed (that would stop the peer again).
t_autoheal_does_not_replay_started_heal(_Config) ->
    [N1, N2] = Nodes = lists:map(fun start_slave_node/1, [ah_started1, ah_started2]),
    try
        ok = rpc:call(N2, ekka, join, [N1]),
        [ok = install_test_guard(N, first_started_then_error) || N <- Nodes],
        true = rpc:cast(N1, net_kernel, disconnect, [N2]),
        ?assertEqual(ok, wait_until(fun() -> split_observed(Nodes) end, 100)),
        ?assertEqual(ok, wait_until(fun() -> joined(Nodes) end, 400)),
        %% The heal admission ran the change, so the retry classifier must not replay it;
        %% the reported error also prevents the application start.
        ok = timer:sleep(3000),
        ?assertEqual([0, 1], lists:sort([guard_calls(N) || N <- Nodes]))
    after
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes),
        snabbkaffe:stop()
    end.

%% A permanent refusal of the heal admission is reported without retrying.
t_autoheal_does_not_retry_permanent_refusal(_Config) ->
    [N1, N2] = Nodes = lists:map(fun start_slave_node/1, [ah_perm1, ah_perm2]),
    try
        ok = rpc:call(N2, ekka, join, [N1]),
        [ok = install_test_guard(N, always_rejected_permanent) || N <- Nodes],
        report_split(Nodes),
        ?assertEqual(ok, wait_until(fun() -> lists:max([guard_calls(N) || N <- Nodes]) >= 1 end, 400)),
        %% Wait longer than the autoheal retry delay: a transient refusal would be retried
        %% by now, a permanent one is not.
        ok = timer:sleep(2200),
        ?assertEqual([0, 1], lists:sort([guard_calls(N) || N <- Nodes])),
        ?assertNotEqual(Nodes, rpc:call(N1, ekka_mnesia, running_nodes, []))
    after
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes),
        snabbkaffe:stop()
    end.

t_autoheal_excludes_successful_target_on_retry(_Config) ->
    check_retry_excludes_target([ah_success1, ah_success2, ah_success3], fun() -> ok end, done).

t_autoheal_excludes_unknown_target_on_retry(_Config) ->
    check_retry_excludes_target([ah_unknown1, ah_unknown2, ah_unknown3],
                                fun() -> exit(unknown_heal_outcome) end, partial).

check_retry_excludes_target(Names, Result, Outcome) ->
    with_retry_split(Names, fun([Coordinator, Finished, Refused]) ->
        ok = watch_recovery_logs(Coordinator),
        mock_heal(Finished, self(), fun(_) -> Result() end),
        mock_heal(Refused, self(), fun
            (1) -> {error, {guard_refused, busy}};
            (2) -> ok
        end),
        ok = ekka_node_monitor:cast(Coordinator, {heal_cluster, [Finished, Refused], []}),
        expect_heals([Finished, Refused, Refused]),
        Id = expect_worker(Coordinator, partition, [Finished, Refused]),
        case Outcome of
            done -> expect_rpc(Id, Finished, 1, membership_confirmed, none);
            partial -> expect_rpc(Id, Finished, 1, unconfirmed, unknown_heal_outcome)
        end,
        expect_rpc(Id, Refused, 1, refused, busy),
        expect_rpc(Id, Refused, 2, membership_confirmed, none),
        Fields = case Outcome of done -> []; partial -> [{unresolved, [Finished]}] end,
        expect_finish(autoheal_worker, [{run_id, Id}, {result, Outcome} | Fields])
    end).

t_autoheal_retry_handoff_keeps_exclusions_and_budget(_Config) ->
    with_retry_split([ah_handoff1, ah_handoff2, ah_handoff3], fun([Keeper, Coordinator, Finished]) ->
        Test = self(),
        ok = rpc:call(Keeper, meck, expect, [ekka_mnesia, cluster_nodes, fun(Kind) ->
            {current_stacktrace, Stack} = process_info(self(), current_stacktrace),
            case Kind =:= all andalso lists:keymember(ekka_autoheal, 1, Stack) of
                true -> Test ! {retry_view, node()};
                false -> ok
            end,
            meck:passthrough([Kind])
        end]),
        mock_heal(Keeper, Test, fun(_) -> {error, {guard_refused, busy}} end),
        mock_heal(Finished, Test, fun(_) -> ok end),
        mock_heal(Coordinator, Test, fun(_) -> {error, {guard_refused, busy}} end),
        ok = ekka_node_monitor:cast(Coordinator, {heal_cluster, [Keeper, Finished], []}),
        expect_heals([Keeper, Finished, Coordinator, Coordinator]),
        receive {retry_view, Keeper} -> ok after 5000 -> error(no_handoff_retry_view) end
    end).

t_autoheal_retries_peers_when_keeper_lacks_handoff(_Config) ->
    with_retry_split([ah_legacy1, ah_legacy2, ah_legacy3, ah_legacy4],
                     fun([Keeper, Coordinator, Finished, Refused]) ->
        Test = self(),
        ok = rpc:call(Keeper, meck, new, [ekka_autoheal, [passthrough, no_link]]),
        ok = rpc:call(Keeper, meck, expect, [ekka_autoheal, continue_heal, fun(Nodes, Excluded, Delay, Budget) ->
            Test ! {handoff_unsupported, node()},
            erlang:raise(error, undef, [{ekka_autoheal, continue_heal, [Nodes, Excluded, Delay, Budget], []}])
        end]),
        mock_heal(Coordinator, Test, fun(_) -> ok end),
        mock_heal(Finished, Test, fun(_) -> ok end),
        mock_heal(Refused, Test, fun
            (1) -> {error, {guard_refused, busy}};
            (2) -> ok
        end),
        ok = ekka_node_monitor:cast(Coordinator, {heal_cluster, [Finished, Refused], []}),
        expect_heals([Finished, Refused, Refused]),
        receive {handoff_unsupported, Keeper} -> ok after 5000 -> error(no_legacy_handoff) end
    end).

with_retry_split(Names, Check) ->
    SplitView = fun(Node, Nodes) ->
        fun() -> {[Node], Nodes -- [Node]} end
    end,
    with_heal_cluster(Names, SplitView, Check).

with_heal_cluster(Names, ViewFun, Check) ->
    [Seed | Peers] = Nodes = lists:map(fun start_slave_node/1, Names),
    try
        [ok = rpc:call(N, ekka, join, [Seed]) || N <- Peers],
        install_view(Nodes, ViewFun),
        Check(Nodes)
    after
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes),
        snabbkaffe:stop()
    end.

%% Start a cluster whose first heal is held in flight. Reports for the first ReportCount
%% nodes arrive while that worker is busy, and the worker is then released.
with_reported_heal(Names, ViewFun, ReportCount, Setup, Check) ->
    with_heal_cluster(Names, ViewFun, fun([N1, N2, N3] = Nodes) ->
        Test = self(),
        mock_blocking_heal(N3, Test),
        mock_heal(N1, Test, fun(_) -> ok end),
        mock_heal(N2, Test, fun(_) -> ok end),
        ok = ekka_node_monitor:cast(N1, {heal_cluster, [N3], []}),
        Worker = receive {heal_started, N3, Pid} -> Pid after 5000 -> error(no_heal_start) end,
        report_partitions(N1, lists:sublist(Nodes, ReportCount)),
        Setup(Nodes),
        Worker ! release,
        Check(Nodes)
    end).

report_partitions(Receiver, Reports) ->
    %% The monitor handles the casts before the subsequent call from the same sender.
    [] = rpc:call(Receiver, erlang, apply, [fun() ->
        [ok = ekka_node_monitor:cast(node(), {report_partition, N}) || N <- Reports],
        ekka_node_monitor:partitions()
    end, []]),
    ok.

install_handoff_mock(N3) ->
    Test = self(),
    ok = rpc:call(N3, meck, new, [ekka_autoheal, [passthrough, no_link]]),
    ok = rpc:call(N3, meck, expect,
                  [ekka_autoheal, continue_heal,
                   fun(Targets, Excluded, Delay, Attempts) ->
                           Test ! {handoff, node(), Targets, Excluded},
                           meck:passthrough([Targets, Excluded, Delay, Attempts])
                   end]),
    ok.

install_view(Nodes, ViewFun) ->
    lists:foreach(
      fun(Node) ->
              ok = rpc:call(Node, meck, new, [ekka_mnesia, [passthrough, no_link]]),
              ok = rpc:call(Node, meck, expect, [ekka_mnesia, cluster_view, ViewFun(Node, Nodes)])
      end, Nodes).

complete_view(_Node, Nodes) ->
    fun() -> {Nodes, []} end.

late_view(Node, [N1, N2, N3]) ->
    fun() ->
            case Node of
                N2 -> {[N2], [N1, N3]};
                _ -> {[N1, N3], [N2]}
            end
    end.

mock_blocking_heal(Node, Test) ->
    ok = rpc:call(Node, meck, new, [ekka_cluster, [passthrough, no_link]]),
    install_blocking_heal(Node, Test).

install_blocking_heal(Node, Test) ->
    ok = rpc:call(Node, persistent_term, put, [{?MODULE, block}, true]),
    ok = rpc:call(Node, meck, expect, [ekka_cluster, heal, fun(shutdown_and_reboot) ->
        notify_heal(Test),
        case persistent_term:get({?MODULE, block}, false) of
            true ->
                persistent_term:put({?MODULE, block}, false),
                Test ! {heal_started, node(), self()},
                receive release -> ok end;
            false ->
                ok
        end
    end]).

mock_heal(Node, Test, Result) ->
    ok = rpc:call(Node, meck, new, [ekka_cluster, [passthrough, no_link]]),
    ok = rpc:call(Node, meck, expect, [ekka_cluster, heal, fun(shutdown_and_reboot) ->
        Key = {?MODULE, heal_attempts},
        Attempt = application:get_env(ekka, Key, 0) + 1,
        ok = application:set_env(ekka, Key, Attempt),
        notify_heal(Test),
        Result(Attempt)
    end]).

%% Queue each notification on the test node before the heal RPC returns.
%% Direct messages from different peers may arrive out of order.
notify_heal(Test) ->
    erpc:call(node(Test), erlang, send, [Test, {heal_called, node()}]).

expect_heals(Nodes) ->
    expect_heal_calls(Nodes),
    receive {heal_called, Node} -> error({unexpected_heal, Node})
    after 2500 -> ok
    end.

expect_heal_calls([]) ->
    ok;
expect_heal_calls([Node | Rest]) ->
    receive
        {heal_called, Target} -> ?assertEqual(Node, Target), expect_heal_calls(Rest)
    after 10000 -> error({heal_not_dispatched, Node})
    end.

install_test_guard(Node, Mode) ->
    Key = {?MODULE, guard_calls},
    ok = rpc:call(Node, application, set_env, [ekka, Key, 0]),
    Guard = fun(_Node, _Targets, Action) ->
        N = application:get_env(ekka, Key, 0) + 1,
        ok = application:set_env(ekka, Key, N),
        case {Mode, N} of
            {first_rejected, 1} -> {error, busy};
            {always_rejected, _} -> {error, busy};
            {always_rejected_permanent, _} -> {error, not_allowed};
            {first_started_then_error, 1} -> _ = Action(), {error, started};
            _ -> Action()
        end
    end,
    ok = rpc:call(Node, ekka, callback, [membership_guard, Guard]).

guard_calls(Node) ->
    rpc:call(Node, application, get_env, [ekka, {?MODULE, guard_calls}, 0]).

split_observed(Nodes) ->
    lists:all(fun(N) -> rpc:call(N, ekka_mnesia, running_nodes, []) =:= [N] end, Nodes).

joined(Nodes) ->
    Sorted = lists:sort(Nodes),
    lists:all(fun(N) -> lists:sort(rpc:call(N, ekka_mnesia, running_nodes, [])) =:= Sorted end, Nodes).
