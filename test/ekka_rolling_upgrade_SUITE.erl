%% Rolling upgrade from EMQX Enterprise e4.4.38 (ekka 0.8.1.18).
-module(ekka_rolling_upgrade_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").

-define(BASE, "0.8.1.18").

all() ->
    [t_join_old_target, t_heal_with_old_coordinator,
     t_forward_after_last_upgrade, t_handoff_after_last_upgrade].

init_per_suite(Config) ->
    Priv = proplists:get_value(priv_dir, Config),
    Old = filename:join(Priv, "ekka-" ++ ?BASE),
    New = filename:join(Priv, "ekka-current"),
    ok = prepare_base(Old),
    ok = prepare_upgrade(New),
    [{old, Old}, {new, New} | Config].

end_per_suite(_) -> ok.

%% Use the released sources, including their Mnesia boot/copy hooks and RPC exports.
prepare_base(Dir) -> prepare_base(Dir, ?BASE).

prepare_base(Dir, Base) ->
    Ebin = filename:join(Dir, "ebin"),
    ok = filelib:ensure_dir(filename:join(Ebin, "ekka.app")),
    Archive = filename:join(Dir, "base.tar"),
    Suite = proplists:get_value(source, ?MODULE:module_info(compile)),
    Repo = filename:dirname(filename:dirname(Suite)),
    Git = open_port({spawn_executable, os:find_executable("git")}, [exit_status,
        {cd, Repo}, {args, ["archive", "-o", Archive, Base, "src", "include"]}]),
    receive {Git, {exit_status, Status}} -> ?assertEqual(0, Status) end,
    ok = erl_tar:extract(Archive, [{cwd, Dir}]),
    Modules = [begin
        {ok, Mod} = compile:file(File, [debug_info, report_errors, {outdir, Ebin},
                                        {i, filename:join(Dir, "include")}]),
        Mod
    end || File <- filelib:wildcard(filename:join([Dir, "src", "*.erl"]))],
    {ok, [{application, ekka, Props}]} = file:consult(filename:join([Dir, "src", "ekka.app.src"])),
    App = {application, ekka, [{modules, Modules}, {vsn, Base} |
                               proplists:delete(modules, proplists:delete(vsn, Props))]},
    write_term(filename:join(Ebin, "ekka.app"), App).

prepare_upgrade(Dir) ->
    Ebin = filename:join(Dir, "ebin"),
    ok = filelib:ensure_dir(filename:join(Ebin, "ekka.app")),
    Built = code:lib_dir(ekka, ebin),
    Files = ["ekka.app" | [filename:basename(F) || F <- filelib:wildcard(filename:join(Built, "*.beam"))]],
    [{ok, _} = file:copy(filename:join(Built, F), filename:join(Ebin, F)) || F <- Files],
    {ok, [{application, ekka, Props}]} = file:consult(filename:join(Ebin, "ekka.app")),
    Bindings = erl_eval:add_binding('VSN', proplists:get_value(vsn, Props), erl_eval:new_bindings()),
    {ok, Appup} = file:script(filename:join(code:lib_dir(ekka, src), "ekka.appup.src"), Bindings),
    write_term(filename:join(Ebin, "ekka.appup"), Appup).

write_term(Path, Term) ->
    file:write_file(Path, io_lib:format("~p.~n", [Term])).

init_per_testcase(_, Config) ->
    Nodes = [C, A, B] = [ekka_ct:start_slave(node, N) || N <- [ru38c, ru38a, ru38b]],
    try
        [begin
            true = rpc:call(N, code, replace_path, [ekka, filename:join(proplists:get_value(old, Config), "ebin")]),
            ok = ekka_autoheal_SUITE:init_app_envs(N),
            ok = rpc:call(N, ekka, start, []),
            {ok, ?BASE} = rpc:call(N, application, get_key, [ekka, vsn])
        end || N <- Nodes],
        [ok = rpc:call(N, ekka, join, [C]) || N <- [A, B]],
        [upgrade(N, Config) || N <- [A, B]],
        false = rpc:call(C, erlang, function_exported, [ekka_autoheal, accept_retained_reports, 1]),
        [{nodes, Nodes} | Config]
    catch Class:Reason:Stack ->
        lists:foreach(fun ekka_ct:stop_slave/1, Nodes),
        erlang:raise(Class, Reason, Stack)
    end.

upgrade(N, Config) ->
    {ok, OldVsn} = rpc:call(N, application, get_key, [ekka, vsn]),
    Monitor = rpc:call(N, erlang, whereis, [ekka_node_monitor]),
    {ok, _} = rpc:call(N, release_handler, upgrade_app, [ekka, proplists:get_value(new, Config)]),
    OldDir = proplists:get_value(old, Config),
    ?assertMatch({ok, _}, rpc:call(N, release_handler, downgrade_script, [ekka, OldVsn, OldDir])),
    ?assert(is_pid(Monitor)),
    ?assertEqual(Monitor, rpc:call(N, erlang, whereis, [ekka_node_monitor])),
    ?assertEqual(true, rpc:call(N, erlang, function_exported, [ekka_autoheal, accept_retained_reports, 1])).

end_per_testcase(_, Config) ->
    lists:foreach(fun ekka_ct:stop_slave/1, proplists:get_value(nodes, Config)).

t_join_old_target(Config) ->
    [C | _] = Nodes = proplists:get_value(nodes, Config),
    ?assertEqual(false, rpc:call(C, erlang, function_exported, [ekka_node_monitor, before_join, 1])),
    X = ekka_ct:start_slave(ekka, ru_join),
    try
        ok = ekka_ct:wait_running(X),
        ?assertEqual(ok, rpc:call(X, ekka, join, [C])),
        ?assert(ekka_autoheal_SUITE:joined([X | Nodes]))
    after
        ekka_ct:stop_slave(X)
    end.

t_heal_with_old_coordinator(Config) ->
    [C, A, B] = proplists:get_value(nodes, Config),
    Test = self(),
    ok = rpc:call(A, ekka, callback, [reboot, fun() ->
        spawn(fun() ->
            Test ! {apps_starting, self()},
            receive start_apps -> Test ! {apps_started, ekka:start()} end
        end),
        ok
    end]),
    ok = rpc:call(B, ekka, callback, [reboot, fun() ->
        Test ! {next_heal, node()},
        ekka:start()
    end]),
    ok = rpc:call(C, ekka_node_monitor, cast, [C, {heal_cluster, [A, B], []}]),
    Worker = receive {apps_starting, Pid} -> Pid after 10000 -> ct:fail(no_worker) end,
    try
        receive {next_heal, B} -> ok after 10000 -> ct:fail(no_next_heal) end,
        ?assertEqual(yes, rpc:call(A, mnesia, system_info, [is_running])),
        ?assertNot(ekka:is_running(A, ekka))
    after
        Worker ! start_apps
    end,
    receive {apps_started, Result} -> ?assertEqual(ok, Result)
    after 10000 -> ct:fail(apps_did_not_start)
    end.

%% The last node upgrades in place. A report forwarded while its monitor is
%% stopped must reach the leader after startup without another partition event.
t_forward_after_last_upgrade(Config) ->
    [C, A, B] = proplists:get_value(nodes, Config),
    upgrade(C, Config),
    ?assertEqual(C, rpc:call(A, ekka_membership, leader, [])),
    Test = self(),
    ok = rpc:call(B, ekka, callback, [reboot, fun() -> Test ! {healed, node(), ekka:start()}, ok end]),
    ok = rpc:call(C, supervisor, terminate_child, [ekka_sup, ekka_node_monitor]),
    ok = rpc:call(C, meck, new, [ekka_autoheal, [passthrough, no_link]]),
    ok = rpc:call(C, meck, expect, [ekka_autoheal, accept_retained_reports, fun(Reports, Receipt) ->
        Result = meck:passthrough([Reports, Receipt]),
        Test ! {forwarded, Reports, Result},
        Result
    end]),
    ok = rpc:call(A, ekka_autoheal, accept_retained_reports, [[B]]),
    receive {forwarded, [B], {error, monitor_not_ready}} -> ok
    after 10000 -> ct:fail(missing_refusal)
    end,
    {ok, _} = rpc:call(C, supervisor, restart_child, [ekka_sup, ekka_node_monitor]),
    receive {forwarded, [B], {ok, _}} -> ok after 10000 -> ct:fail(report_lost) end,
    receive {healed, B, ok} -> ok after 10000 -> ct:fail(reporter_not_healed) end.

%% Every member reports. A confirms the Mnesia restart, but its Ekka monitor
%% stays down through three explicit refusals of C's final handoff.
t_handoff_after_last_upgrade(Config) ->
    [C, A, B] = proplists:get_value(nodes, Config),
    upgrade(C, Config),
    ok = rpc:call(B, ekka, leave, []),
    ?assertEqual(lists:sort([A, C]), lists:sort(rpc:call(C, ekka_mnesia, running_nodes, []))),
    Test = self(),
    ok = rpc:call(A, ekka, callback, [reboot, fun() -> Test ! peer_healed, ok end]),
    ok = rpc:call(C, ekka, callback, [reboot, fun() -> Test ! {coordinator_healed, ekka:start()}, ok end]),
    ok = rpc:call(A, meck, new, [ekka_autoheal, [passthrough, no_link]]),
    ok = rpc:call(A, meck, expect, [ekka_autoheal, continue_heal, fun(Nodes, Excluded, Delay, Attempts) ->
        Result = meck:passthrough([Nodes, Excluded, Delay, Attempts]),
        Test ! {handoff, Nodes, Result},
        Result
    end]),
    ok = rpc:call(C, ekka_autoheal, accept_retained_reports, [[A, C]]),
    receive peer_healed -> ok after 10000 -> ct:fail(peer_not_healed) end,
    [receive {handoff, [C], {error, monitor_not_ready}} -> ok
     after 5000 -> ct:fail(missing_handoff_attempt)
     end || _ <- lists:seq(1, 3)],
    ok = rpc:call(A, ekka, start, []),
    receive {handoff, [C], ok} -> ok after 10000 -> ct:fail(handoff_lost) end,
    receive {coordinator_healed, ok} -> ok after 10000 -> ct:fail(coordinator_not_healed) end,
    receive peer_healed -> ct:fail(peer_healed_twice) after 0 -> ok end.
